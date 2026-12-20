use alloy_primitives::{Address, B256, Bytes, U256};
use serde::{Deserialize, Serialize};

pub const FORMAT: u32 = 1;

#[derive(Debug, thiserror::Error)]
pub enum WireError {
    #[error("frame of {len} bytes has no format tag")]
    NoFormat { len: usize },
    #[error("format {found}, this build reads {FORMAT}")]
    Format { found: u32 },
    #[error(transparent)]
    Layout(#[from] bincode::Error),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Notification {
    Committed { new: Box<Chain> },
    Reorged { old: Box<Chain>, new: Box<Chain> },
    Reverted { old: Box<Chain> },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chain {
    /// Blocks before the tip, ascending by number.
    pub earlier: Vec<Block>,
    pub tip: Block,
    /// State after the last block, one entry per account the chain touched.
    pub accounts: Vec<AccountChange>,
    /// Code of every touched account that has code, once per code hash.
    pub contracts: Vec<Contract>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Block {
    pub number: u64,
    pub hash: B256,
    pub parent_hash: B256,
    /// RLP of the header.
    pub header: Bytes,
    /// RLP of the withdrawal list, absent before Shanghai.
    pub withdrawals: Option<Bytes>,
    pub transactions: Vec<Transaction>,
    /// One per transaction, in order.
    pub receipts: Vec<Receipt>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transaction {
    pub hash: B256,
    pub sender: Address,
    /// EIP-2718 encoding.
    pub raw: Bytes,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub tx_type: u8,
    pub success: bool,
    pub cumulative_gas_used: u64,
    pub logs: Vec<Log>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Log {
    pub address: Address,
    pub topics: Vec<B256>,
    pub data: Bytes,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountChange {
    pub address: Address,
    /// Absent when the account does not exist after the chain.
    pub info: Option<Account>,
    /// True when every slot not listed in `storage` is now zero.
    pub storage_wiped: bool,
    /// Slot and its value after the chain.
    pub storage: Vec<(U256, U256)>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    pub balance: U256,
    pub nonce: u64,
    pub code_hash: B256,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contract {
    pub code_hash: B256,
    pub code: Bytes,
}

impl Chain {
    pub fn first(&self) -> &Block {
        self.earlier.first().unwrap_or(&self.tip)
    }

    pub fn blocks(&self) -> impl Iterator<Item = &Block> {
        self.earlier.iter().chain(std::iter::once(&self.tip))
    }
}

impl Notification {
    pub fn encode(&self) -> Result<Vec<u8>, WireError> {
        let mut frame = FORMAT.to_le_bytes().to_vec();
        bincode::serialize_into(&mut frame, self)?;
        Ok(frame)
    }

    pub fn decode(frame: &[u8]) -> Result<Self, WireError> {
        let (tag, body) = frame
            .split_first_chunk::<4>()
            .ok_or(WireError::NoFormat { len: frame.len() })?;
        let found = u32::from_le_bytes(*tag);
        if found != FORMAT {
            return Err(WireError::Format { found });
        }
        Ok(bincode::deserialize(body)?)
    }
}
