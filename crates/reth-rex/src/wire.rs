use alloy_eips::eip2718::Encodable2718;
use reth::primitives::EthPrimitives;
use reth::providers::CanonStateNotification;
use reth_execution_types::Chain;
use rex_wire::{
    Account, AccountChange, Block, Contract, Log, Notification, Receipt, Transaction, WireError,
};

#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error(transparent)]
    Wire(#[from] WireError),
    #[error("chain with no blocks")]
    EmptyChain,
}

pub fn frame(notification: &CanonStateNotification<EthPrimitives>) -> Result<Vec<u8>, FrameError> {
    let notification = match notification {
        CanonStateNotification::Commit { new } => Notification::Committed { new: chain(new)? },
        CanonStateNotification::Reorg { old, new } if new.is_empty() => {
            Notification::Reverted { old: chain(old)? }
        }
        CanonStateNotification::Reorg { old, new } => Notification::Reorged {
            old: chain(old)?,
            new: chain(new)?,
        },
    };
    Ok(notification.encode()?)
}

fn chain(chain: &Chain<EthPrimitives>) -> Result<Box<rex_wire::Chain>, FrameError> {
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

    let mut contracts: Vec<Contract> = bundle
        .contracts
        .iter()
        .map(|(code_hash, code)| Contract {
            code_hash: *code_hash,
            code: code.original_bytes(),
        })
        .chain(bundle.state().values().filter_map(|account| {
            let info = account.info.as_ref()?;
            let code = info.code.as_ref()?;
            Some(Contract {
                code_hash: info.code_hash,
                code: code.original_bytes(),
            })
        }))
        .collect();
    contracts.sort_unstable_by_key(|contract| contract.code_hash);
    contracts.dedup_by_key(|contract| contract.code_hash);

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
        contracts,
    }))
}
