use alloy_eips::eip2718::Encodable2718;
use alloy_primitives::{B256, Bytes, KECCAK256_EMPTY};
use lru::LruCache;
use reth::primitives::EthPrimitives;
use reth::providers::{CanonStateNotification, StateProviderFactory};
use reth_execution_types::Chain;
use reth_tracing::tracing::warn;
use rex_wire::{
    Account, AccountChange, Block, Contract, Log, Notification, Receipt, Transaction, WireError,
};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error(transparent)]
    Wire(#[from] WireError),
    #[error("chain with no blocks")]
    EmptyChain,
}

const CODES: NonZeroUsize = NonZeroUsize::new(8192).unwrap();

pub struct Codes {
    recent: LruCache<B256, Bytes>,
    pub looked_up: usize,
}

impl Default for Codes {
    fn default() -> Self {
        Self {
            recent: LruCache::new(CODES),
            looked_up: 0,
        }
    }
}

pub fn frame(
    notification: &CanonStateNotification<EthPrimitives>,
    state: &impl StateProviderFactory,
    known: &mut Codes,
) -> Result<Vec<u8>, FrameError> {
    known.looked_up = 0;
    let notification = match notification {
        CanonStateNotification::Commit { new } => Notification::Committed {
            new: chain(new, state, known)?,
        },
        CanonStateNotification::Reorg { old, new } if new.is_empty() => Notification::Reverted {
            old: chain(old, state, known)?,
        },
        CanonStateNotification::Reorg { old, new } => Notification::Reorged {
            old: chain(old, state, known)?,
            new: chain(new, state, known)?,
        },
    };
    Ok(notification.encode()?)
}

fn chain(
    chain: &Chain<EthPrimitives>,
    state: &impl StateProviderFactory,
    known: &mut Codes,
) -> Result<Box<rex_wire::Chain>, FrameError> {
    let mut earlier: Vec<Block> = chain
        .blocks_and_receipts()
        .map(|(block, receipts)| Block {
            number: block.header().number,
            hash: block.hash(),
            parent_hash: block.header().parent_hash,
            header: alloy_rlp::encode(block.header()).into(),
            withdrawals: block
                .body()
                .withdrawals
                .as_ref()
                .map(|withdrawals| alloy_rlp::encode(withdrawals).into()),
            transactions: block
                .body()
                .transactions
                .iter()
                .zip(block.senders())
                .map(|(transaction, sender)| Transaction {
                    hash: *transaction.tx_hash(),
                    sender: *sender,
                    raw: transaction.encoded_2718().into(),
                })
                .collect(),
            receipts: receipts
                .iter()
                .map(|receipt| Receipt {
                    tx_type: u8::from(receipt.tx_type),
                    success: receipt.success,
                    cumulative_gas_used: receipt.cumulative_gas_used,
                    logs: receipt
                        .logs
                        .iter()
                        .map(|log| Log {
                            address: log.address,
                            topics: log.data.topics().to_vec(),
                            data: log.data.data.clone(),
                        })
                        .collect(),
                })
                .collect(),
        })
        .collect();
    let tip = earlier.pop().ok_or(FrameError::EmptyChain)?;

    let bundle = chain.execution_outcome().state();

    let mut codes: BTreeMap<B256, Bytes> = bundle
        .contracts
        .iter()
        .map(|(code_hash, code)| (*code_hash, code.original_bytes()))
        .collect();
    let mut unsent = BTreeSet::new();
    for info in bundle
        .state()
        .values()
        .filter_map(|account| account.info.as_ref())
    {
        match &info.code {
            Some(code) => {
                codes
                    .entry(info.code_hash)
                    .or_insert_with(|| code.original_bytes());
            }
            None if info.code_hash == KECCAK256_EMPTY => {
                codes.entry(KECCAK256_EMPTY).or_default();
            }
            None => {
                unsent.insert(info.code_hash);
            }
        }
    }
    for (code_hash, code) in &codes {
        known.recent.put(*code_hash, code.clone());
    }
    unsent.retain(|code_hash| match known.recent.get(code_hash) {
        Some(code) => {
            codes.insert(*code_hash, code.clone());
            false
        }
        None => true,
    });
    if !unsent.is_empty() {
        known.looked_up += unsent.len();
        match state.latest() {
            Ok(latest) => {
                for code_hash in unsent {
                    match latest.bytecode_by_hash(&code_hash) {
                        Ok(Some(code)) => {
                            let code = code.original_bytes();
                            known.recent.put(code_hash, code.clone());
                            codes.insert(code_hash, code);
                        }
                        Ok(None) => warn!(target: "reth-rex", %code_hash, "code not found"),
                        Err(error) => {
                            warn!(target: "reth-rex", %code_hash, %error, "code lookup failed")
                        }
                    }
                }
            }
            Err(error) => {
                warn!(target: "reth-rex", codes = unsent.len(), %error, "code lookup failed")
            }
        }
    }

    let mut accounts: Vec<AccountChange> = bundle
        .state()
        .iter()
        .map(|(address, account)| {
            let mut storage: Vec<_> = account
                .storage
                .iter()
                .map(|(slot, value)| (*slot, value.present_value))
                .collect();
            storage.sort_unstable_by_key(|(slot, _)| *slot);
            AccountChange {
                address: *address,
                info: account.info.as_ref().map(|info| Account {
                    balance: info.balance,
                    nonce: info.nonce,
                    code_hash: info.code_hash,
                }),
                storage_wiped: account.status.was_destroyed(),
                storage,
            }
        })
        .collect();
    accounts.sort_unstable_by_key(|account| account.address);

    Ok(Box::new(rex_wire::Chain {
        earlier,
        tip,
        accounts,
        contracts: codes
            .into_iter()
            .map(|(code_hash, code)| Contract { code_hash, code })
            .collect(),
    }))
}
