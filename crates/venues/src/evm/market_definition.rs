//! What the on-chain venues share when they resolve a market definition from
//! contract views: reading a view at one block, reading a token, and the
//! parts of a naming rule every one of them uses.
//!
//! A resolver is a pure function over decoded view results, plus a thin async
//! fetch that reads those views through a [`ViewCall`]. The caller decides
//! which block the views are read at, so a bounded backfill can resolve the
//! state its range starts in, and supplies the transport, so recording and
//! tests share the decoding.

use super::abi::{Word, encode_call, word_to_u128};
use super::hex::{address_hex, hex_data};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;

/// The chain's native token, which a zero token address stands for.
pub const NATIVE_SYMBOL: &str = "MON";
pub const NATIVE_DECIMALS: u32 = 18;

/// Spot or perpetual.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    Spot,
    Perp,
}

/// `eth_call(to, data)` at the block resolution reads, returning the call's
/// return data. Empty return data means the contract is not there at that
/// block, which the resolvers report as an unlisted market.
pub trait ViewCall {
    fn call(&self, to: String, data: Vec<u8>) -> impl Future<Output = Result<Vec<u8>, String>>;
}

impl<F, Fut> ViewCall for F
where
    F: Fn(String, Vec<u8>) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, String>>,
{
    fn call(&self, to: String, data: Vec<u8>) -> impl Future<Output = Result<Vec<u8>, String>> {
        self(to, data)
    }
}

/// Call `signature` on `to` with `args`.
pub async fn view(
    call: &impl ViewCall,
    to: &str,
    signature: &str,
    args: &[Word],
) -> Result<Vec<u8>, String> {
    call.call(to.to_owned(), encode_call(signature, args))
        .await
        .map_err(|error| format!("{signature} on {to}: {error}"))
}

/// Word `index` of `data` as an integer.
pub fn word_u128(data: &[u8], index: usize, field: &str) -> Result<u128, String> {
    data.get(index * 32..index * 32 + 32)
        .and_then(word_to_u128)
        .ok_or_else(|| format!("{field} is missing or too large"))
}

/// Word `index` of `data` as an address.
pub fn word_address(data: &[u8], index: usize, field: &str) -> Result<[u8; 20], String> {
    let word = data
        .get(index * 32..index * 32 + 32)
        .ok_or_else(|| format!("{field} is missing"))?;
    if word[..12].iter().any(|byte| *byte != 0) {
        return Err(format!("{field} is not an address"));
    }
    Ok(word[12..].try_into().unwrap())
}

/// The string an ABI `string` return holds, or a `bytes32` padded with
/// zeros, as some older tokens return from `symbol()`.
pub fn decode_string(data: &[u8]) -> Result<String, String> {
    let text = if data.len() == 32 {
        data
    } else {
        let offset = usize::try_from(word_u128(data, 0, "string offset")?)
            .map_err(|_| "string offset is too large".to_owned())?;
        let len_end = offset
            .checked_add(32)
            .ok_or_else(|| "string offset is too large".to_owned())?;
        let length = data
            .get(offset..len_end)
            .and_then(word_to_u128)
            .and_then(|length| usize::try_from(length).ok())
            .ok_or_else(|| "string length is missing".to_owned())?;
        let str_end = len_end
            .checked_add(length)
            .ok_or_else(|| "string is truncated".to_owned())?;
        data.get(len_end..str_end)
            .ok_or_else(|| "string is truncated".to_owned())?
    };
    let text: Vec<u8> = text.iter().copied().take_while(|byte| *byte != 0).collect();
    String::from_utf8(text).map_err(|_| "string is not UTF-8".to_owned())
}

/// A token as a market names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Token {
    /// Lowercase `0x` hex; the zero address for the native token.
    pub address: String,
    /// As the token's `symbol()` spells it, or [`NATIVE_SYMBOL`].
    pub symbol: String,
    pub decimals: u32,
}

impl Token {
    pub fn native() -> Self {
        Self::native_for(NATIVE_SYMBOL, NATIVE_DECIMALS)
    }

    /// Native gas token descriptor for an arbitrary EVM chain.
    pub fn native_for(symbol: &str, decimals: u32) -> Self {
        Self {
            address: address_hex(&[0; 20]),
            symbol: symbol.to_owned(),
            decimals,
        }
    }
}

/// The token at `address`: its `symbol()` and `decimals()`, or the native
/// token (`NATIVE_SYMBOL` / `NATIVE_DECIMALS`) for the zero address.
pub async fn fetch_token(call: &impl ViewCall, address: [u8; 20]) -> Result<Token, String> {
    fetch_token_with_native(call, address, NATIVE_SYMBOL, NATIVE_DECIMALS).await
}

/// The token at `address`, using `(native_symbol, native_decimals)` for the
/// zero address so non-Monad EVM chains resolve their own gas token symbol.
pub async fn fetch_token_with_native(
    call: &impl ViewCall,
    address: [u8; 20],
    native_symbol: &str,
    native_decimals: u32,
) -> Result<Token, String> {
    if address == [0; 20] {
        return Ok(Token::native_for(native_symbol, native_decimals));
    }
    let to = address_hex(&address);
    let symbol = decode_string(&view(call, &to, "symbol()", &[]).await?)
        .map_err(|error| format!("symbol() on {to}: {error}"))?;
    let decimals = word_u128(&view(call, &to, "decimals()", &[]).await?, 0, "decimals()")?;
    Ok(Token {
        address: to,
        symbol,
        decimals: u32::try_from(decimals)
            .ok()
            .filter(|decimals| *decimals <= 38)
            .ok_or_else(|| format!("token {} has {decimals} decimals", hex_data(address)))?,
    })
}

/// A name part from a venue's spelling: uppercase ASCII letters and digits
/// only, normalizing Tether's `"USD₮0"` (`₮` -> `T`) so omnichain USDT0 keeps
/// its canonical quote name (`USDT0`), while `XAUt0` is `XAUT0` and `cbBTC` is `CBBTC`.
pub fn symbol_part(venue: &str, value: &str) -> Result<String, String> {
    let part: String = value
        .chars()
        .filter_map(|ch| {
            if ch.is_ascii_alphanumeric() {
                Some(ch.to_ascii_uppercase())
            } else if ch == '₮' {
                Some('T')
            } else {
                None
            }
        })
        .collect();
    if part.is_empty() {
        return Err(format!("{venue} name {value:?} has no letters or digits"));
    }
    Ok(part)
}

/// Refuse two markets given one instrument ID. `markets` pairs each
/// instrument ID with the native ID it was resolved from.
pub fn ensure_distinct_names<'a>(
    venue: &str,
    markets: impl IntoIterator<Item = (&'a str, String)>,
) -> Result<(), String> {
    let mut names = DistinctNames::new(format!("{venue} markets"));
    for (instrument, native) in markets {
        names.insert(instrument, native)?;
    }
    Ok(())
}

/// The instrument IDs resolved so far, each with the native ID it came from,
/// to refuse two markets given one instrument ID as they resolve.
pub struct DistinctNames {
    /// What the native IDs are, venue included: `Coinbase products`.
    label: String,
    names: BTreeMap<String, String>,
}

impl DistinctNames {
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            names: BTreeMap::new(),
        }
    }

    /// Record that `native` resolved to `instrument`, refusing it if another
    /// native ID already did.
    pub fn insert(&mut self, instrument: &str, native: impl ToString) -> Result<(), String> {
        let native = native.to_string();
        if let Some(other) = self.names.insert(instrument.to_owned(), native.clone()) {
            return Err(format!(
                "{} {other} and {native} would both be {instrument}",
                self.label
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod testing {
    //! Recorded view results, served the way an RPC would.
    use super::*;
    use std::collections::HashMap;

    /// Answers `(to, call data)` from recorded return data, both in hex;
    /// anything unrecorded returns empty data, as a missing contract does.
    pub(crate) struct RecordedViews(pub HashMap<(String, String), String>);

    impl RecordedViews {
        pub(crate) fn new(entries: &[(&str, &str, &[Word], &str)]) -> Self {
            Self(
                entries
                    .iter()
                    .map(|(to, signature, args, result)| {
                        (
                            (
                                to.to_ascii_lowercase(),
                                hex_data(encode_call(signature, args)),
                            ),
                            (*result).to_owned(),
                        )
                    })
                    .collect(),
            )
        }
    }

    impl ViewCall for RecordedViews {
        async fn call(&self, to: String, data: Vec<u8>) -> Result<Vec<u8>, String> {
            let result = self
                .0
                .get(&(to.to_ascii_lowercase(), hex_data(&data)))
                .map_or("0x", String::as_str);
            super::super::hex::decode_hex_data(result).map_err(|error| error.to_string())
        }
    }

    /// Views read from a live JSON-RPC endpoint at `latest`.
    pub(crate) fn live(url: &'static str) -> impl ViewCall {
        let http = reqwest::Client::new();
        move |to: String, data: Vec<u8>| {
            let http = http.clone();
            async move {
                let request = serde_json::json!({
                    "jsonrpc": "2.0", "id": 1, "method": "eth_call",
                    "params": [{"to": to, "data": hex_data(&data)}, "latest"],
                });
                let mut delay = std::time::Duration::from_millis(500);
                for _ in 0..8 {
                    let response = http
                        .post(url)
                        .json(&request)
                        .send()
                        .await
                        .map_err(|error| error.to_string())?;
                    if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
                        tokio::time::sleep(delay).await;
                        delay *= 2;
                        continue;
                    }
                    let body: serde_json::Value =
                        response.json().await.map_err(|error| error.to_string())?;
                    let Some(result) = body["result"].as_str() else {
                        // A revert: the view does not answer for this market.
                        return Ok(Vec::new());
                    };
                    return super::super::hex::decode_hex_data(result)
                        .map_err(|error| error.to_string());
                }
                Err("rate limited".to_owned())
            }
        }
    }

    /// The public Monad RPC.
    pub(crate) const MONAD_RPC: &str = "https://rpc.monad.xyz";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strings_decode_as_abi_strings_or_padded_bytes32() {
        let usdc = super::super::hex::decode_hex_data(
            "0x0000000000000000000000000000000000000000000000000000000000000020\
             0000000000000000000000000000000000000000000000000000000000000004\
             5553444300000000000000000000000000000000000000000000000000000000",
        )
        .unwrap();
        assert_eq!(decode_string(&usdc).unwrap(), "USDC");
        let mut padded = [0u8; 32];
        padded[..3].copy_from_slice(b"MKR");
        assert_eq!(decode_string(&padded).unwrap(), "MKR");
        assert!(decode_string(&[]).is_err());
    }

    #[test]
    fn name_parts_keep_letters_and_digits() {
        assert_eq!(symbol_part("TEST", "XAUt0").unwrap(), "XAUT0");
        assert_eq!(symbol_part("TEST", "USD₮0").unwrap(), "USDT0");
        assert_eq!(symbol_part("TEST", "SOL_v2").unwrap(), "SOLV2");
        assert_eq!(symbol_part("TEST", "weETH").unwrap(), "WEETH");
        assert_eq!(symbol_part("TEST", "BRK.B").unwrap(), "BRKB");
        assert_eq!(symbol_part("TEST", "1000PEPE").unwrap(), "1000PEPE");
        assert!(symbol_part("TEST", "_").is_err());
        assert!(symbol_part("TEST", "/-").is_err());
    }

    #[test]
    fn two_markets_with_one_name_are_refused() {
        let error = ensure_distinct_names(
            "TEST",
            [
                ("TEST.AUSDC", "0xa".to_owned()),
                ("TEST.AUSDC", "0xb".to_owned()),
            ],
        )
        .unwrap_err();
        assert_eq!(error, "TEST markets 0xa and 0xb would both be TEST.AUSDC");
    }

    #[test]
    fn decode_string_rejects_overflowing_offset_and_length() {
        let mut bad_offset = vec![0u8; 64];
        bad_offset[24..32].copy_from_slice(&u64::MAX.to_be_bytes());
        assert!(decode_string(&bad_offset).is_err());

        let mut bad_length = vec![0u8; 64];
        bad_length[31] = 32;
        bad_length[56..64].copy_from_slice(&u64::MAX.to_be_bytes());
        assert!(decode_string(&bad_length).is_err());
    }
}
