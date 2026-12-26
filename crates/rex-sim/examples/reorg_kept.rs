use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
use alloy_provider::{Provider, ProviderBuilder};
use alloy_rpc_client::BatchRequest;
use alloy_rpc_types::BlockId;
use hashbrown::{HashMap, HashSet};
use revm::DatabaseRef;
use rex_cons::NotificationStream;
use rex_sim::RexSim;
use rex_sim::state::{StateSnapshot, StaticState};
use rex_wire::{AccountChange, Chain, Notification};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{info, warn};

const READERS: usize = 32;
const BATCH: usize = 500;
const APPLY_TIMEOUT: Duration = Duration::from_secs(30);

fn joined(first: &Chain, second: &Chain) -> Chain {
    let mut accounts: HashMap<Address, AccountChange> = first
        .accounts
        .iter()
        .map(|change| (change.address, change.clone()))
        .collect();
    for change in &second.accounts {
        let merged = accounts.entry(change.address).or_default();
        let mut storage: HashMap<U256, U256> = merged.storage.iter().copied().collect();
        storage.extend(change.storage.iter().copied());
        *merged = AccountChange {
            storage: storage.into_iter().collect(),
            ..change.clone()
        };
    }
    let mut earlier: Vec<_> = first.blocks().chain(second.blocks()).cloned().collect();
    let tip = earlier.pop().expect("a chain has a tip");
    Chain {
        earlier,
        tip,
        accounts: accounts.into_values().collect(),
        contracts: [first.contracts.clone(), second.contracts.clone()].concat(),
    }
}

fn unlisted(committed: &Chain, old: &Chain) -> usize {
    let listed: HashSet<(Address, Option<U256>)> = keys(old).collect();
    keys(committed).filter(|key| !listed.contains(key)).count()
}

fn keys(chain: &Chain) -> impl Iterator<Item = (Address, Option<U256>)> {
    chain.accounts.iter().flat_map(|change| {
        std::iter::once((change.address, None)).chain(
            change
                .storage
                .iter()
                .map(|(slot, _)| (change.address, Some(*slot))),
        )
    })
}

fn read(state: &Arc<StaticState>, chain: &Chain) -> JoinHandle<()> {
    let snapshot = state.snapshot();
    let unknown: Vec<_> = keys(chain)
        .filter(|(address, slot)| match slot {
            Some(slot) => !snapshot.storage.contains_key(&(*address, *slot)),
            None => !snapshot.accounts.contains_key(address),
        })
        .collect();
    let state = Arc::clone(state);
    tokio::task::spawn_blocking(move || {
        std::thread::scope(|scope| {
            for share in unknown.chunks(unknown.len().div_ceil(READERS).max(1)) {
                let state = &state;
                scope.spawn(move || {
                    let failed = share
                        .iter()
                        .filter(|(address, slot)| match slot {
                            Some(slot) => state.storage_ref(*address, *slot).is_err(),
                            None => state.basic_ref(*address).is_err(),
                        })
                        .count();
                    if failed > 0 {
                        warn!(failed, of = share.len(), "reads failed");
                    }
                });
            }
        });
    })
}

async fn differing(provider: &impl Provider, snapshot: &StateSnapshot) -> eyre::Result<usize> {
    let block = BlockId::hash(snapshot.block_hash);
    let mut differing = 0;

    let slots: Vec<_> = snapshot.storage.iter().collect();
    for share in slots.chunks(BATCH) {
        let mut batch = BatchRequest::new(provider.client());
        let answers = share
            .iter()
            .map(|((address, slot), _)| {
                batch.add_call::<_, U256>("eth_getStorageAt", &(address, slot, block))
            })
            .collect::<Result<Vec<_>, _>>()?;
        batch.send().await?;
        for (((address, slot), kept), answer) in share.iter().zip(answers) {
            let node = answer.await?;
            if node != **kept {
                differing += 1;
                warn!(%address, %slot, %kept, %node, "slot differs");
            }
        }
    }

    let accounts: Vec<_> = snapshot.accounts.iter().collect();
    for share in accounts.chunks(BATCH) {
        let mut batch = BatchRequest::new(provider.client());
        let answers = share
            .iter()
            .map(|(address, _)| {
                Ok::<_, eyre::Report>((
                    batch.add_call::<_, U256>("eth_getBalance", &(address, block))?,
                    batch.add_call::<_, U256>("eth_getTransactionCount", &(address, block))?,
                    batch.add_call::<_, Bytes>("eth_getCode", &(address, block))?,
                ))
            })
            .collect::<Result<Vec<_>, _>>()?;
        batch.send().await?;
        for ((address, kept), (balance, nonce, code)) in share.iter().zip(answers) {
            let node = (
                balance.await?,
                nonce.await?.to::<u64>(),
                keccak256(code.await?),
            );
            if node != (kept.balance, kept.nonce, kept.code_hash) {
                differing += 1;
                warn!(%address, ?kept, ?node, "account differs");
            }
        }
    }

    Ok(differing)
}

#[tokio::main]
async fn main() -> eyre::Result<()> {
    tracing_subscriber::fmt::init();

    let args: Vec<String> = std::env::args().collect();
    let [_, rex, rpc, most_slots, rehearse_every] = args.as_slice() else {
        eyre::bail!("reorg_kept <rex> <rpc> <most slots> <rehearse every n blocks, 0 for never>");
    };
    let most_slots: usize = most_slots.parse()?;
    let rehearse_every: u64 = rehearse_every.parse()?;

    let provider = ProviderBuilder::new().connect_http(rpc.parse()?);
    let mut stream = NotificationStream::new(rex.clone());
    let (to_sim, from_stream) = mpsc::channel(1);
    let (state, _ready, mut updates) = RexSim::builder()
        .rpc_endpoint(rpc)
        .build()
        .spawn(from_stream);

    let mut committed: Option<Box<Chain>> = None;
    let mut reading: Option<JoinHandle<()>> = None;

    loop {
        let notification = stream.next().await;
        let before = state.snapshot();
        let last = committed.take();

        let (new, sent) = match notification {
            Notification::Reverted { old } => {
                warn!(block = old.tip.number, "chain reverted");
                to_sim.send(Notification::Reverted { old }).await?;
                continue;
            }
            Notification::Reorged { old, new } => {
                let unlisted = last
                    .filter(|last| last.tip.hash == old.tip.hash)
                    .map(|last| unlisted(&last, &old));
                info!(
                    block = new.tip.number,
                    replaced = old.blocks().count(),
                    old_accounts = old.accounts.len(),
                    old_slots = old.accounts.iter().map(|a| a.storage.len()).sum::<usize>(),
                    ?unlisted,
                    "reorg"
                );
                (new.clone(), Notification::Reorged { old, new })
            }
            Notification::Committed { new } => match last {
                Some(last)
                    if rehearse_every > 0
                        && new.tip.number % rehearse_every == 0
                        && last.tip.hash == new.first().parent_hash =>
                {
                    let sent = Notification::Reorged {
                        new: Box::new(joined(&last, &new)),
                        old: last,
                    };
                    (new, sent)
                }
                _ => (new.clone(), Notification::Committed { new }),
            },
        };

        let is_reorg = matches!(sent, Notification::Reorged { .. });
        let tip: B256 = new.tip.hash;
        to_sim.send(sent).await?;
        let applied = tokio::time::timeout(
            APPLY_TIMEOUT,
            updates.wait_for(|update| update.block_hash == tip),
        )
        .await
        .is_ok();
        if !applied {
            warn!(block = new.tip.number, "not applied");
            continue;
        }

        if is_reorg {
            let after = state.snapshot();
            match differing(&provider, &after).await {
                Ok(differing) => info!(
                    block = after.block,
                    accounts_before = before.accounts.len(),
                    slots_before = before.storage.len(),
                    accounts_kept = after.accounts.len(),
                    slots_kept = after.storage.len(),
                    differing,
                    "compared with the node"
                ),
                Err(error) => warn!(block = after.block, %error, "not compared"),
            }
        }

        if state.snapshot().storage.len() < most_slots
            && reading.as_ref().is_none_or(|reading| reading.is_finished())
        {
            reading = Some(read(&state, &new));
        }
        committed = Some(new);
    }
}
