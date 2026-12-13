//! Polymarket CLOB (`POLYMARKET`) market definitions: binary and categorical
//! outcome tokens traded on Polymarket's Central Limit Order Book, looked up
//! from the public CLOB REST API (`GET /book?token_id=...` and
//! `GET /markets/{condition_id}`), and the instrument ID every installation
//! gives each token.
//!
//! A host names the books it wants by Polymarket's native CLOB token ID
//! (`asset_id`): `{"token_id": "6356300951..."}` (optionally alongside a
//! human-readable `"comment"` string, which recorders ignore).
//!
//! The naming rule:
//! `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>`, where:
//! - `<SLUG>` is the market's `market_slug` uppercased, keeping ASCII
//!   alphanumerics and dashes (collapsing repeated/edge dashes), truncated to
//!   at most 32 characters;
//! - `<OUTCOME>` is the token's `outcome` label sanitized the same way and
//!   truncated to at most 12 characters;
//! - `<HASH8>` is the first 8 uppercase hex characters of `SHA-256(token_id)`.
//!
//! The hex hash suffix guarantees collision-freedom across truncated slugs and
//! guarantees no Polymarket symbol ends in `'P'` (so `is_perp_symbol` is always
//! `false`). Every Polymarket book sizes directly in outcome shares (base
//! units), so `POLYMARKET` is in `BASE_UNIT_VENUES`.

pub mod live;
pub mod orders;
pub mod rest;
pub mod signing;
pub mod units;

#[cfg(test)]
mod order_entry_tests;

pub use live::{
    PolymarketBalanceParams, PolymarketLiveConfig, PolymarketNetwork,
    connect_polymarket_live_venue, read_polymarket_wallet_balances,
};
pub use rest::PolymarketMarketInfo;
pub use signing::{PolymarketApiCredentials, PolymarketSignatureType, PolymarketSigner};

use crate::market_rest::{DistinctNames, get_json, parse_positive_decimal};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// The instrument ID prefix.
pub const VENUE: &str = "POLYMARKET";
/// Production Polymarket CLOB REST API root.
pub const DEFAULT_REST_URL: &str = "https://clob.polymarket.com";
/// Production Polymarket CLOB authenticated User WebSocket endpoint.
pub const DEFAULT_USER_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

const SLUG_MAX_LEN: usize = 32;
const OUTCOME_MAX_LEN: usize = 12;
const TOKEN_HASH_HEX_LEN: usize = 8;
/// A 256-bit unsigned integer has at most 78 decimal digits.
const MAX_TOKEN_ID_LEN: usize = 80;

/// A Polymarket book as a host lists it: one entry of a Polymarket recorder's
/// recorded instruments file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    /// Polymarket CLOB ERC-1155 outcome token ID (`asset_id`, decimal digits).
    pub token_id: String,
}

/// Everything needed to read one Polymarket token's recording, as the CLOB
/// REST API described it when the market was resolved. Recorders write it into
/// each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>`.
    pub instrument: String,
    /// Native CLOB token ID (`asset_id`).
    pub token_id: String,
    /// On-chain CTF condition ID (`0x...`).
    pub condition_id: String,
    /// Always `"prediction"`.
    pub kind: String,
    /// Market URL slug reported by `GET /markets/{condition_id}`.
    pub market_slug: String,
    /// Outcome label for this token, e.g. `"Yes"`, `"No"`, or `"FURIA"`.
    pub outcome: String,
    /// Quote/settlement currency (`"USDC"`).
    pub quote: String,
    /// Minimum price increment as reported at resolution (note: Polymarket can
    /// change a market's tick size dynamically while it trades).
    pub tick_size: String,
    /// Minimum order size in outcome shares as reported at resolution.
    pub min_order_size: String,
    /// Whether the market uses Polymarket's NegRisk exchange adapter.
    pub neg_risk: bool,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot.
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }
}

/// Whether `token_id` is a valid Polymarket CLOB token ID and safe as an
/// archive market directory name: non-empty ASCII digits within 256-bit width.
pub fn is_valid_token_id(token_id: &str) -> bool {
    !token_id.is_empty()
        && token_id.len() <= MAX_TOKEN_ID_LEN
        && token_id.bytes().all(|byte| byte.is_ascii_digit())
}

/// Short uppercase hex prefix of `SHA-256(token_id)`.
pub fn token_id_hash8(token_id: &str) -> String {
    let digest = Sha256::digest(token_id.as_bytes());
    let mut out = String::with_capacity(TOKEN_HASH_HEX_LEN);
    for byte in &digest[..TOKEN_HASH_HEX_LEN / 2] {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02X}");
    }
    out
}

fn sanitize_part(raw: &str, max_len: usize, field: &str) -> Result<String, String> {
    let mut out = String::with_capacity(raw.len().min(max_len));
    let mut pending_dash = false;
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() {
            if pending_dash && !out.is_empty() {
                if out.len() + 1 >= max_len {
                    break;
                }
                out.push('-');
            }
            pending_dash = false;
            if out.len() >= max_len {
                break;
            }
            out.push((byte as char).to_ascii_uppercase());
        } else if byte == b'-' || byte == b' ' {
            pending_dash = true;
        }
    }
    if out.is_empty() {
        return Err(format!(
            "Polymarket {field} {raw:?} has no ASCII letters or digits"
        ));
    }
    Ok(out)
}

/// The deterministic instrument ID the naming rule gives a Polymarket token:
/// `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>`.
pub fn instrument_id(market_slug: &str, outcome: &str, token_id: &str) -> Result<String, String> {
    if !is_valid_token_id(token_id) {
        return Err(format!(
            "Polymarket token_id {token_id:?} must be 1..={MAX_TOKEN_ID_LEN} ASCII digits"
        ));
    }
    let slug = sanitize_part(market_slug, SLUG_MAX_LEN, "market_slug")?;
    let outcome = sanitize_part(outcome, OUTCOME_MAX_LEN, "outcome")?;
    let hash = token_id_hash8(token_id);
    Ok(format!("{VENUE}.{slug}_{outcome}_{hash}"))
}

/// Subset of `GET /book?token_id=<token_id>` needed for market resolution.
#[derive(Clone, Debug, Deserialize)]
pub struct BookSummary {
    /// Condition ID (`0x...`).
    pub market: String,
    pub asset_id: String,
    #[serde(default)]
    pub tick_size: Option<String>,
    #[serde(default)]
    pub min_order_size: Option<String>,
    #[serde(default)]
    pub neg_risk: Option<bool>,
}

/// One outcome token in `GET /markets/{condition_id}`.
#[derive(Clone, Debug, Deserialize)]
pub struct ClobMarketToken {
    pub token_id: String,
    pub outcome: String,
}

/// Subset of `GET /markets/{condition_id}` needed for market resolution.
#[derive(Clone, Debug, Deserialize)]
pub struct ClobMarket {
    pub condition_id: String,
    pub market_slug: String,
    #[serde(default)]
    pub enable_order_book: bool,
    #[serde(default)]
    pub closed: bool,
    #[serde(default)]
    pub archived: bool,
    #[serde(default)]
    pub neg_risk: bool,
    #[serde(default)]
    pub minimum_tick_size: Option<f64>,
    #[serde(default)]
    pub minimum_order_size: Option<f64>,
    #[serde(default)]
    pub tokens: Vec<ClobMarketToken>,
}

fn decimal_field(
    preferred: Option<&str>,
    fallback: Option<f64>,
    token_id: &str,
    field: &str,
) -> Result<String, String> {
    if let Some(raw) = preferred {
        let trimmed = raw.trim();
        if parse_positive_decimal(trimmed).is_some() {
            return Ok(trimmed.to_string());
        }
        return Err(format!(
            "Polymarket token {token_id} has invalid {field} {raw:?}"
        ));
    }
    if let Some(num) = fallback
        && num.is_finite()
        && num > 0.0
    {
        return Ok(num.to_string());
    }
    Err(format!("Polymarket token {token_id} is missing {field}"))
}

/// Resolve Polymarket token definitions from pre-fetched book summaries and
/// market metadata. Pure function shared between live startup and unit tests.
pub fn resolve_tokens(
    requested: &[MarketId],
    books: &BTreeMap<String, BookSummary>,
    markets_by_condition: &BTreeMap<String, ClobMarket>,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = DistinctNames::new("Polymarket");
    let mut definitions = Vec::with_capacity(requested.len());

    for entry in requested {
        if !is_valid_token_id(&entry.token_id) {
            return Err(format!(
                "Polymarket token_id {:?} must be 1..={MAX_TOKEN_ID_LEN} ASCII digits",
                entry.token_id
            ));
        }
        let book = books.get(&entry.token_id).ok_or_else(|| {
            format!(
                "Polymarket CLOB has no order book for token {}",
                entry.token_id
            )
        })?;
        if book.asset_id != entry.token_id {
            return Err(format!(
                "Polymarket /book for {} returned asset_id {}",
                entry.token_id, book.asset_id
            ));
        }
        let condition_id = book.market.trim();
        if condition_id.is_empty() {
            return Err(format!(
                "Polymarket /book for {} returned empty condition_id",
                entry.token_id
            ));
        }
        let market = markets_by_condition.get(condition_id).ok_or_else(|| {
            format!(
                "Polymarket CLOB has no market metadata for condition {condition_id} (token {})",
                entry.token_id
            )
        })?;
        if !market.enable_order_book {
            return Err(format!(
                "Polymarket market {} ({condition_id}) does not have the CLOB order book enabled",
                market.market_slug
            ));
        }
        if market.archived {
            return Err(format!(
                "Polymarket market {} ({condition_id}) is archived",
                market.market_slug
            ));
        }
        if market.closed {
            return Err(format!(
                "Polymarket market {} ({condition_id}) is closed",
                market.market_slug
            ));
        }
        let token = market
            .tokens
            .iter()
            .find(|t| t.token_id == entry.token_id)
            .ok_or_else(|| {
                format!(
                    "Polymarket market {} ({condition_id}) does not list token {}",
                    market.market_slug, entry.token_id
                )
            })?;
        let tick_size = decimal_field(
            book.tick_size.as_deref(),
            market.minimum_tick_size,
            &entry.token_id,
            "tick_size",
        )?;
        let min_order_size = decimal_field(
            book.min_order_size.as_deref(),
            market.minimum_order_size,
            &entry.token_id,
            "min_order_size",
        )?;
        let instrument = instrument_id(&market.market_slug, &token.outcome, &entry.token_id)?;
        names.insert(&instrument, &entry.token_id)?;
        definitions.push(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument,
            token_id: entry.token_id.clone(),
            condition_id: market.condition_id.clone(),
            kind: "prediction".to_string(),
            market_slug: market.market_slug.clone(),
            outcome: token.outcome.clone(),
            quote: "USDC".to_string(),
            tick_size,
            min_order_size,
            neg_risk: book.neg_risk.unwrap_or(market.neg_risk),
        });
    }

    Ok(definitions)
}

/// Fetch Polymarket market definitions from the CLOB REST API.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    rest_url: &str,
    requested: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    if requested.is_empty() {
        return Ok(Vec::new());
    }
    for entry in requested {
        if !is_valid_token_id(&entry.token_id) {
            return Err(format!(
                "Polymarket token_id {:?} must be 1..={MAX_TOKEN_ID_LEN} ASCII digits",
                entry.token_id
            ));
        }
    }
    let base = rest_url.trim_end_matches('/');
    let mut books = BTreeMap::new();
    let mut condition_ids = Vec::new();
    for entry in requested {
        if books.contains_key(&entry.token_id) {
            continue;
        }
        let url = reqwest::Url::parse_with_params(
            &format!("{base}/book"),
            &[("token_id", entry.token_id.as_str())],
        )
        .map_err(|error| format!("bad Polymarket REST URL {rest_url}: {error}"))?;
        let summary: BookSummary = get_json(http, "Polymarket", url.as_str()).await?;
        let cond = summary.market.trim().to_string();
        if !cond.is_empty() && !condition_ids.contains(&cond) {
            condition_ids.push(cond);
        }
        books.insert(entry.token_id.clone(), summary);
    }

    let mut markets_by_condition = BTreeMap::new();
    for condition_id in condition_ids {
        let mut url = reqwest::Url::parse(base)
            .map_err(|error| format!("bad Polymarket REST URL {rest_url}: {error}"))?;
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| format!("bad Polymarket REST URL {rest_url}"))?;
            segments.push("markets");
            segments.push(&condition_id);
        }
        let market: ClobMarket = get_json(http, "Polymarket", url.as_str()).await?;
        markets_by_condition.insert(condition_id, market);
    }

    resolve_tokens(requested, &books, &markets_by_condition)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FED_YES_TOKEN: &str =
        "63563009510989471204377539732457086916124654411092982704760023438039220215330";
    const FED_NO_TOKEN: &str =
        "36342864926284644003283595741257595655709757799681943153551982143131732331338";
    const FED_CONDITION: &str =
        "0xf6e7c89ec4b5d3c887ed9b70dfbcac9392e287367783ce475d32e8c16ed9f61c";

    const CS2_FURIA_TOKEN: &str =
        "747921247543481632931576307790588580630641755632817666420376361163248631808";
    const CS2_CONDITION: &str =
        "0x01a74ef4ea8ad51c3f614669868d0b5b1c000000000000000000000000000000";

    /// Trimmed real `GET /book?token_id=...` response for Fed Jan 2027 Yes.
    const SAMPLE_FED_BOOK_JSON: &str = r#"{
        "market": "0xf6e7c89ec4b5d3c887ed9b70dfbcac9392e287367783ce475d32e8c16ed9f61c",
        "asset_id": "63563009510989471204377539732457086916124654411092982704760023438039220215330",
        "timestamp": "1796974684348",
        "hash": "0901d8f1cfda58dab003d1a91bb0ce89e705256f",
        "bids": [{"price": "0.31", "size": "29808.38"}],
        "asks": [{"price": "0.32", "size": "58926.54"}],
        "min_order_size": "5",
        "tick_size": "0.01",
        "neg_risk": true,
        "last_trade_price": "0.310"
    }"#;

    /// Trimmed real `GET /markets/{condition_id}` response for Fed Jan 2027.
    const SAMPLE_FED_MARKET_JSON: &str = r#"{
        "enable_order_book": true,
        "active": true,
        "closed": false,
        "archived": false,
        "accepting_orders": true,
        "minimum_order_size": 5,
        "minimum_tick_size": 0.01,
        "condition_id": "0xf6e7c89ec4b5d3c887ed9b70dfbcac9392e287367783ce475d32e8c16ed9f61c",
        "market_slug": "will-there-be-no-change-in-fed-interest-rates-after-the-january-2027-meeting-20260729233815505",
        "neg_risk": true,
        "tokens": [
            {
                "token_id": "63563009510989471204377539732457086916124654411092982704760023438039220215330",
                "outcome": "Yes",
                "price": 0.315,
                "winner": false
            },
            {
                "token_id": "36342864926284644003283595741257595655709757799681943153551982143131732331338",
                "outcome": "No",
                "price": 0.685,
                "winner": false
            }
        ]
    }"#;

    #[test]
    fn pins_instrument_id_naming_rule_and_never_reads_as_perp() {
        let fed_yes = instrument_id(
            "will-there-be-no-change-in-fed-interest-rates-after-the-january-2027-meeting-20260729233815505",
            "Yes",
            FED_YES_TOKEN,
        )
        .unwrap();
        let expected_hash = token_id_hash8(FED_YES_TOKEN);
        assert_eq!(expected_hash.len(), 8);
        assert_eq!(
            fed_yes,
            format!("POLYMARKET.WILL-THERE-BE-NO-CHANGE-IN-FED-I_YES_{expected_hash}")
        );

        let cs2 = instrument_id("cs2-furia-ts7-2026-12-11", "FURIA", CS2_FURIA_TOKEN).unwrap();
        assert_eq!(
            cs2,
            format!(
                "POLYMARKET.CS2-FURIA-TS7-2026-12-11_FURIA_{}",
                token_id_hash8(CS2_FURIA_TOKEN)
            )
        );

        // Even an "Up" outcome never ends in 'P', so `is_perp_symbol` is false.
        let btc_up = instrument_id("btc-updown-15m-1796970000", "Up", FED_NO_TOKEN).unwrap();
        let sym = crate::market_rest::instrument_symbol(&btc_up);
        assert!(!monte_core::is_perp_symbol(sym));
        assert!(sym.len() <= SLUG_MAX_LEN + 1 + OUTCOME_MAX_LEN + 1 + TOKEN_HASH_HEX_LEN);
    }

    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        let pinned = [(
            "btc-updown-5m-1796977800",
            "Up",
            "680365523289402212777539161929193033256950430613224179496882687630311948288",
            "POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172",
        )];
        for (slug, outcome, token_id, expected) in pinned {
            assert_eq!(
                instrument_id(slug, outcome, token_id).unwrap(),
                expected,
                "{slug} ({outcome}) must keep its archived name"
            );
        }
    }

    #[test]
    fn resolves_real_trimmed_clob_responses() {
        let book: BookSummary = serde_json::from_str(SAMPLE_FED_BOOK_JSON).unwrap();
        let market: ClobMarket = serde_json::from_str(SAMPLE_FED_MARKET_JSON).unwrap();

        let books = BTreeMap::from([(FED_YES_TOKEN.to_string(), book)]);
        let markets = BTreeMap::from([(FED_CONDITION.to_string(), market)]);
        let requested = vec![MarketId {
            token_id: FED_YES_TOKEN.to_string(),
        }];

        let defs = resolve_tokens(&requested, &books, &markets).unwrap();
        assert_eq!(defs.len(), 1);
        let def = &defs[0];
        assert_eq!(def.schema_version, DEFINITION_SCHEMA_VERSION);
        assert_eq!(def.token_id, FED_YES_TOKEN);
        assert_eq!(def.condition_id, FED_CONDITION);
        assert_eq!(def.kind, "prediction");
        assert_eq!(def.outcome, "Yes");
        assert_eq!(def.quote, "USDC");
        assert_eq!(def.tick_size, "0.01");
        assert_eq!(def.min_order_size, "5");
        assert!(def.neg_risk);
        assert_eq!(
            def.instrument,
            format!(
                "POLYMARKET.WILL-THERE-BE-NO-CHANGE-IN-FED-I_YES_{}",
                token_id_hash8(FED_YES_TOKEN)
            )
        );

        // Round-trip MarketDefinition with deny_unknown_fields.
        let raw = serde_json::to_string(def).unwrap();
        let parsed: MarketDefinition = serde_json::from_str(&raw).unwrap();
        assert_eq!(&parsed, def);
    }

    #[test]
    fn refuses_invalid_closed_archived_and_unlisted_markets() {
        let book: BookSummary = serde_json::from_str(SAMPLE_FED_BOOK_JSON).unwrap();
        let mut market: ClobMarket = serde_json::from_str(SAMPLE_FED_MARKET_JSON).unwrap();

        // Non-digit token ID, empty token ID, and non-alphanumeric slug/outcome parts.
        let err = resolve_tokens(
            &[MarketId {
                token_id: "0xabc".to_string(),
            }],
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .unwrap_err();
        assert!(err.contains("ASCII digits"), "{err}");
        assert!(instrument_id("---", "Yes", CS2_FURIA_TOKEN).is_err());
        assert!(instrument_id("valid-slug", "???", CS2_FURIA_TOKEN).is_err());
        assert!(is_valid_token_id(CS2_FURIA_TOKEN));
        assert!(!is_valid_token_id(""));
        assert!(!is_valid_token_id(CS2_CONDITION));

        // Token missing from /book response map.
        let err = resolve_tokens(
            &[MarketId {
                token_id: FED_YES_TOKEN.to_string(),
            }],
            &BTreeMap::new(),
            &BTreeMap::from([(FED_CONDITION.to_string(), market.clone())]),
        )
        .unwrap_err();
        assert!(err.contains("no order book"), "{err}");

        // Mismatched book.asset_id.
        let mut mismatched_book = book.clone();
        mismatched_book.asset_id = FED_NO_TOKEN.to_string();
        let err = resolve_tokens(
            &[MarketId {
                token_id: FED_YES_TOKEN.to_string(),
            }],
            &BTreeMap::from([(FED_YES_TOKEN.to_string(), mismatched_book)]),
            &BTreeMap::from([(FED_CONDITION.to_string(), market.clone())]),
        )
        .unwrap_err();
        assert!(err.contains("returned asset_id"), "{err}");

        // Missing condition_id in /markets map.
        let err = resolve_tokens(
            &[MarketId {
                token_id: FED_YES_TOKEN.to_string(),
            }],
            &BTreeMap::from([(FED_YES_TOKEN.to_string(), book.clone())]),
            &BTreeMap::new(),
        )
        .unwrap_err();
        assert!(err.contains("no market metadata"), "{err}");

        // Token not listed under market.tokens.
        let mut unlisted_market = market.clone();
        unlisted_market
            .tokens
            .retain(|t| t.token_id != FED_YES_TOKEN);
        let err = resolve_tokens(
            &[MarketId {
                token_id: FED_YES_TOKEN.to_string(),
            }],
            &BTreeMap::from([(FED_YES_TOKEN.to_string(), book.clone())]),
            &BTreeMap::from([(FED_CONDITION.to_string(), unlisted_market)]),
        )
        .unwrap_err();
        assert!(err.contains("does not list token"), "{err}");

        // Closed market.
        market.closed = true;
        let err = resolve_tokens(
            &[MarketId {
                token_id: FED_YES_TOKEN.to_string(),
            }],
            &BTreeMap::from([(FED_YES_TOKEN.to_string(), book.clone())]),
            &BTreeMap::from([(FED_CONDITION.to_string(), market.clone())]),
        )
        .unwrap_err();
        assert!(err.contains("closed"), "{err}");

        // Archived market.
        market.closed = false;
        market.archived = true;
        let err = resolve_tokens(
            &[MarketId {
                token_id: FED_YES_TOKEN.to_string(),
            }],
            &BTreeMap::from([(FED_YES_TOKEN.to_string(), book.clone())]),
            &BTreeMap::from([(FED_CONDITION.to_string(), market.clone())]),
        )
        .unwrap_err();
        assert!(err.contains("archived"), "{err}");

        // Order book disabled.
        market.archived = false;
        market.enable_order_book = false;
        let err = resolve_tokens(
            &[MarketId {
                token_id: FED_YES_TOKEN.to_string(),
            }],
            &BTreeMap::from([(FED_YES_TOKEN.to_string(), book.clone())]),
            &BTreeMap::from([(FED_CONDITION.to_string(), market.clone())]),
        )
        .unwrap_err();
        assert!(err.contains("order book enabled"), "{err}");

        // Duplicate token ID.
        market.enable_order_book = true;
        let err = resolve_tokens(
            &[
                MarketId {
                    token_id: FED_YES_TOKEN.to_string(),
                },
                MarketId {
                    token_id: FED_YES_TOKEN.to_string(),
                },
            ],
            &BTreeMap::from([(FED_YES_TOKEN.to_string(), book)]),
            &BTreeMap::from([(FED_CONDITION.to_string(), market)]),
        )
        .unwrap_err();
        assert!(err.contains("would both be"), "{err}");
    }

    #[test]
    fn falls_back_to_market_minimums_when_book_omits_tick_or_min_order_size() {
        let mut book: BookSummary = serde_json::from_str(SAMPLE_FED_BOOK_JSON).unwrap();
        let mut market: ClobMarket = serde_json::from_str(SAMPLE_FED_MARKET_JSON).unwrap();
        book.tick_size = None;
        book.min_order_size = None;
        book.neg_risk = None;

        let defs = resolve_tokens(
            &[MarketId {
                token_id: FED_YES_TOKEN.to_string(),
            }],
            &BTreeMap::from([(FED_YES_TOKEN.to_string(), book.clone())]),
            &BTreeMap::from([(FED_CONDITION.to_string(), market.clone())]),
        )
        .unwrap();
        assert_eq!(defs[0].tick_size, "0.01");
        assert_eq!(defs[0].min_order_size, "5");
        assert!(defs[0].neg_risk);

        // Missing on both book and market fails.
        market.minimum_tick_size = None;
        let err = resolve_tokens(
            &[MarketId {
                token_id: FED_YES_TOKEN.to_string(),
            }],
            &BTreeMap::from([(FED_YES_TOKEN.to_string(), book)]),
            &BTreeMap::from([(FED_CONDITION.to_string(), market)]),
        )
        .unwrap_err();
        assert!(err.contains("missing tick_size"), "{err}");
    }

    #[test]
    fn distinct_outcomes_for_same_condition_get_distinct_names() {
        let yes_book = BookSummary {
            market: FED_CONDITION.to_string(),
            asset_id: FED_YES_TOKEN.to_string(),
            tick_size: Some("0.01".to_string()),
            min_order_size: Some("5".to_string()),
            neg_risk: Some(true),
        };
        let no_book = BookSummary {
            market: FED_CONDITION.to_string(),
            asset_id: FED_NO_TOKEN.to_string(),
            tick_size: Some("0.01".to_string()),
            min_order_size: Some("5".to_string()),
            neg_risk: Some(true),
        };
        let market: ClobMarket = serde_json::from_str(SAMPLE_FED_MARKET_JSON).unwrap();
        let defs = resolve_tokens(
            &[
                MarketId {
                    token_id: FED_YES_TOKEN.to_string(),
                },
                MarketId {
                    token_id: FED_NO_TOKEN.to_string(),
                },
            ],
            &BTreeMap::from([
                (FED_YES_TOKEN.to_string(), yes_book),
                (FED_NO_TOKEN.to_string(), no_book),
            ]),
            &BTreeMap::from([(FED_CONDITION.to_string(), market)]),
        )
        .unwrap();
        assert_eq!(defs.len(), 2);
        assert_ne!(defs[0].instrument, defs[1].instrument);
        assert_eq!(defs[0].outcome, "Yes");
        assert_eq!(defs[1].outcome, "No");
    }
}
