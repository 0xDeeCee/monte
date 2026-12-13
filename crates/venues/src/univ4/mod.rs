//! Multi-chain Uniswap v4 pool identity and pool manager storage layout.
//!
//! Every v4 pool lives in one contract, the pool manager, and is named by its
//! pool ID: the keccak hash of its [`PoolKey`]. The manager keeps each pool's
//! state in a mapping and exposes its storage through `extsload`, so a pool's
//! price, active liquidity, and per-tick liquidity can be read at any block
//! without a lens contract. [`state_slot`] and its neighbours give the slots,
//! following v4's `StateLibrary`.
pub mod definition;
pub mod oe;

use crate::evm::abi::{Word, address_word, int_word, uint_word};
use crate::evm::hex::{address_hex, hash_hex, parse_hash32};
use sha3::{Digest, Keccak256};

/// The pool manager on Monad mainnet (chain 143).
pub const MONAD_POOL_MANAGER: &str = "0x188d586ddcf52439676ca21a244753fa19f9ea8e";

/// The Uniswap v4 `PoolManager` on chain `chain_id`.
pub fn pool_manager(chain_id: u64) -> Result<&'static str, String> {
    let chain = crate::clmm::require_chain(definition::VENUE, chain_id)?;
    chain.univ4_pool_manager.ok_or_else(|| {
        format!(
            "{} on chain {chain_id} ({}) has no default PoolManager configured",
            definition::VENUE,
            chain.name
        )
    })
}

pub use crate::clmm::MONAD_WRAPPED_NATIVE;

/// The fee a pool with this bit set in its key's fee charges is set by its
/// hooks (`LPFeeLibrary.DYNAMIC_FEE_FLAG`).
pub const DYNAMIC_FEE_FLAG: u32 = 0x80_0000;
/// Fees are in pips: millionths of the amount swapped.
pub const PIPS_DENOMINATOR: u32 = 1_000_000;
/// The price range a tick can take (`TickMath.MIN_TICK`, `MAX_TICK`).
pub const MIN_TICK: i32 = -887_272;
pub const MAX_TICK: i32 = 887_272;

/// The pool manager's `pools` mapping (`StateLibrary.POOLS_SLOT`).
const POOLS_SLOT: u128 = 6;
/// Offsets of `Pool.State` fields from a pool's state slot.
const LIQUIDITY_OFFSET: u128 = 3;
const TICKS_OFFSET: u128 = 4;
const TICK_BITMAP_OFFSET: u128 = 5;

/// What a pool is: its two currencies (`currency0` sorts below `currency1`,
/// and the zero address is the native token), its fee, its tick spacing, and
/// its hooks contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolKey {
    pub currency0: [u8; 20],
    pub currency1: [u8; 20],
    /// In pips, or [`DYNAMIC_FEE_FLAG`] for a fee the hooks set.
    pub fee: u32,
    pub tick_spacing: i32,
    pub hooks: [u8; 20],
}

impl PoolKey {
    /// The pool ID: `keccak256(abi.encode(key))`.
    pub fn id(&self) -> [u8; 32] {
        keccak(&[
            address_word(&self.currency0),
            address_word(&self.currency1),
            uint_word(u128::from(self.fee)),
            int_word(i128::from(self.tick_spacing)),
            address_word(&self.hooks),
        ])
    }

    /// The pool ID as lowercase `0x` hex, as the manager's events carry it.
    pub fn id_hex(&self) -> String {
        hash_hex(&self.id())
    }

    /// Refuse a key that is not the pool `pool_id` names: the pool ID is the
    /// key's hash, so a key copied wrong cannot pass for the pool.
    pub fn ensure_id(&self, pool_id: &str) -> Result<(), String> {
        let id = parse_hash32(pool_id).map_err(|error| format!("pool ID {pool_id:?}: {error}"))?;
        if self.id() != id {
            return Err(format!(
                "the pool key listed for {} hashes to {}: a field of it is wrong",
                hash_hex(&id),
                self.id_hex()
            ));
        }
        Ok(())
    }
}

/// `keccak256` of `words` laid end to end.
fn keccak(words: &[Word]) -> Word {
    let mut hasher = Keccak256::new();
    for word in words {
        hasher.update(word);
    }
    hasher.finalize().into()
}

/// `slot + offset`, as a big-endian 256-bit add.
fn slot_plus(slot: Word, offset: u128) -> Word {
    let mut out = slot;
    let mut carry = offset;
    for byte in out.iter_mut().rev() {
        if carry == 0 {
            break;
        }
        let sum = u128::from(*byte) + (carry & 0xff);
        *byte = sum as u8;
        carry = (carry >> 8) + (sum >> 8);
    }
    out
}

/// The slot holding `pool`'s `Slot0`: its price, tick, and fees.
pub fn state_slot(pool: &[u8; 32]) -> Word {
    keccak(&[*pool, uint_word(POOLS_SLOT)])
}

/// The slot holding `pool`'s active liquidity.
pub fn liquidity_slot(pool: &[u8; 32]) -> Word {
    slot_plus(state_slot(pool), LIQUIDITY_OFFSET)
}

/// The slot holding the first word of `pool`'s `TickInfo` for `tick`:
/// `liquidityGross` in its low 128 bits and `liquidityNet` in its high.
pub fn tick_slot(pool: &[u8; 32], tick: i32) -> Word {
    keccak(&[
        int_word(i128::from(tick)),
        slot_plus(state_slot(pool), TICKS_OFFSET),
    ])
}

/// The slot holding `pool`'s tick bitmap word `word`: bit `b` is set when
/// compressed tick `word * 256 + b` (a tick divided by the tick spacing) has
/// liquidity referencing it.
pub fn tick_bitmap_slot(pool: &[u8; 32], word: i16) -> Word {
    keccak(&[
        int_word(i128::from(word)),
        slot_plus(state_slot(pool), TICK_BITMAP_OFFSET),
    ])
}

/// A pool's `Slot0`, unpacked: `sqrtPriceX96` in the low 160 bits, then
/// `tick` (24 bits, signed), `protocolFee` (24), and `lpFee` (24).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slot0 {
    /// Big-endian, 20 bytes: it can exceed `u128`.
    pub sqrt_price_x96: [u8; 20],
    pub tick: i32,
    /// The protocol's cut, per direction: zero-for-one in the low 12 bits,
    /// one-for-zero in the next 12.
    pub protocol_fee: u32,
    pub lp_fee: u32,
}

impl Slot0 {
    pub fn decode(word: &Word) -> Self {
        let bits = |from_low: usize, count: usize| -> u32 {
            // Bits `from_low..from_low + count`, counted from the word's
            // least significant bit; at most 24 here.
            let mut value = 0u32;
            for bit in (0..count).rev() {
                let index = from_low + bit;
                let byte = word[31 - index / 8];
                value = (value << 1) | u32::from((byte >> (index % 8)) & 1);
            }
            value
        };
        let raw_tick = bits(160, 24);
        let tick = ((raw_tick << 8) as i32) >> 8;
        Self {
            sqrt_price_x96: word[12..].try_into().unwrap(),
            tick,
            protocol_fee: bits(184, 24),
            lp_fee: bits(208, 24),
        }
    }

    /// Whether the pool has been initialized: an uninitialized pool's price
    /// is zero.
    pub fn is_initialized(&self) -> bool {
        self.sqrt_price_x96.iter().any(|byte| *byte != 0)
    }
}

/// The fee a swap in one direction pays, in pips: the protocol's cut for that
/// direction (`protocol_fee` already shifted to it, 12 bits) combined with
/// the LP fee, as `ProtocolFeeLibrary.calculateSwapFee` combines them.
pub fn swap_fee(protocol_fee: u32, lp_fee: u32) -> u32 {
    let protocol_fee = protocol_fee & 0xfff;
    let lp_fee = lp_fee & 0xff_ffff;
    protocol_fee + lp_fee - protocol_fee * lp_fee / PIPS_DENOMINATOR
}

/// The fee selling `currency0` for `currency1` pays (zero for one).
pub fn zero_for_one_fee(protocol_fee: u32, lp_fee: u32) -> u32 {
    swap_fee(protocol_fee & 0xfff, lp_fee)
}

/// The fee buying `currency0` with `currency1` pays (one for zero).
pub fn one_for_zero_fee(protocol_fee: u32, lp_fee: u32) -> u32 {
    swap_fee(protocol_fee >> 12, lp_fee)
}

/// `address` as lowercase `0x` hex.
pub fn address_string(address: &[u8; 20]) -> String {
    address_hex(address)
}

#[cfg(test)]
mod tests;
