use alloy_eips::eip2718::Encodable2718;
use reth_ethereum_primitives::EthPrimitives;
use reth_execution_types::Chain;
use reth_exex_types::ExExNotification;
use reth_exex_types::serde_bincode_compat::ExExNotification as BincodeExExNotification;
use rex_wire::{
    Account, AccountChange, Block, Contract, Log, Notification, Receipt, Transaction, WireError,
};

#[derive(Debug, thiserror::Error)]
pub enum BridgeError {
    #[error(transparent)]
    Legacy(#[from] bincode::Error),
    #[error(transparent)]
    Wire(#[from] WireError),
    #[error("upstream sent a chain with no blocks")]
    EmptyChain,
}

pub fn decode_legacy(frame: &[u8]) -> Result<ExExNotification, BridgeError> {
    let notification: BincodeExExNotification<'_, EthPrimitives> = bincode::deserialize(frame)?;
    Ok(notification.into())
}

pub fn reframe(frame: &[u8]) -> Result<Vec<u8>, BridgeError> {
    Ok(notification(&decode_legacy(frame)?)?.encode()?)
}

pub fn notification(legacy: &ExExNotification) -> Result<Notification, BridgeError> {
    Ok(match legacy {
        ExExNotification::ChainCommitted { new } => Notification::Committed { new: chain(new)? },
        ExExNotification::ChainReorged { old, new } => Notification::Reorged {
            old: chain(old)?,
            new: chain(new)?,
        },
        ExExNotification::ChainReverted { old } => Notification::Reverted { old: chain(old)? },
    })
}

pub fn chain(chain: &Chain) -> Result<Box<rex_wire::Chain>, BridgeError> {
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
    let tip = earlier.pop().ok_or(BridgeError::EmptyChain)?;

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
