//! QFEX HMAC-SHA256 authentication for both the Trade WebSocket (`wss://trade.qfex.com`)
//! and the private REST API (`https://api.qfex.com`).
//!
//! Signature formula (per `docs.qfex.com/websocket/channels/trade/authenticate`):
//! `hex(HMAC-SHA256(secret, "{nonce}:{unix_ts}"))`
//! where `nonce` is a cryptographically random hex string (max 100 chars,
//! unique within a 15-minute window) and `unix_ts` is Unix epoch seconds.

use crate::signing::hmac;
use rand::RngCore;
use serde_json::{Value, json};
use sha2::Sha256;
use zeroize::Zeroizing;

/// Credentials for an authenticated QFEX session.
#[derive(Clone)]
pub struct QfexCredentials {
    pub api_key: String,
    api_secret: Zeroizing<String>,
    /// Optional subaccount UUID. When `None`, the primary account is used.
    pub account_id: Option<String>,
    /// Optional builder code UUID attached at Trade WebSocket auth.
    pub builder_code: Option<String>,
}

impl std::fmt::Debug for QfexCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QfexCredentials")
            .field("api_key", &self.api_key)
            .field("api_secret", &"<redacted>")
            .field("account_id", &self.account_id)
            .field("builder_code", &self.builder_code)
            .finish()
    }
}

impl QfexCredentials {
    pub fn new(
        api_key: impl Into<String>,
        api_secret: impl Into<String>,
        account_id: Option<String>,
        builder_code: Option<String>,
    ) -> Self {
        Self {
            api_key: api_key.into().trim().to_string(),
            api_secret: Zeroizing::new(api_secret.into().trim().to_string()),
            account_id: account_id
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            builder_code: builder_code
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
        }
    }

    pub fn api_secret(&self) -> &str {
        self.api_secret.as_str()
    }
}

/// Generate a cryptographically random 16-byte (32 hex char) nonce, matching
/// QFEX's reference SDK examples.
pub fn random_nonce_hex() -> String {
    let mut bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

/// Compute `hex(HMAC-SHA256(secret, "{nonce}:{unix_ts}"))`.
pub fn sign_hmac_hex(secret: &str, nonce: &str, unix_ts: u64) -> String {
    let payload = format!("{nonce}:{unix_ts}");
    hex::encode(hmac::<Sha256>(secret.as_bytes(), payload.as_bytes()))
}

/// Build the Trade WebSocket `auth` JSON message.
pub fn build_ws_auth_message(creds: &QfexCredentials, nonce: &str, unix_ts: u64) -> Value {
    let signature = sign_hmac_hex(creds.api_secret(), nonce, unix_ts);
    let mut params = serde_json::Map::new();
    params.insert(
        "hmac".to_string(),
        json!({
            "public_key": creds.api_key,
            "nonce": nonce,
            "unix_ts": unix_ts,
            "signature": signature,
        }),
    );
    if let Some(account_id) = &creds.account_id {
        params.insert("account_id".to_string(), Value::String(account_id.clone()));
    }
    if let Some(builder_code) = &creds.builder_code {
        params.insert(
            "builder_code".to_string(),
            Value::String(builder_code.clone()),
        );
    }
    json!({
        "type": "auth",
        "params": Value::Object(params),
    })
}

/// Build the Trade WebSocket connection URL with `?api_key=...`.
pub fn trade_ws_url_with_key(base_ws_url: &str, api_key: &str) -> String {
    if base_ws_url.contains('?') {
        format!("{base_ws_url}&api_key={api_key}")
    } else if let Some((_, rest)) = base_ws_url.split_once("://")
        && !rest.contains('/')
    {
        format!("{base_ws_url}/?api_key={api_key}")
    } else {
        format!("{base_ws_url}?api_key={api_key}")
    }
}

/// Build the HTTP authentication headers for QFEX private REST endpoints.
pub fn build_rest_auth_headers(
    creds: &QfexCredentials,
    nonce: &str,
    unix_ts: u64,
) -> Vec<(&'static str, String)> {
    let signature = sign_hmac_hex(creds.api_secret(), nonce, unix_ts);
    let mut headers = vec![
        ("x-qfex-public-key", creds.api_key.clone()),
        ("x-qfex-nonce", nonce.to_string()),
        ("x-qfex-timestamp", unix_ts.to_string()),
        ("x-qfex-hmac-signature", signature),
    ];
    if let Some(account_id) = &creds.account_id {
        headers.push(("x-qfex-requested-account-id", account_id.clone()));
    }
    headers
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Vector computed directly with QFEX's Python reference snippet:
    /// `hmac.new(b"qfex_secret_test_key", b"c0ffee0123456789abcdef0123456789:1760545414", hashlib.sha256).hexdigest()`
    #[test]
    fn hmac_matches_python_reference_sdk_vector() {
        let sig = sign_hmac_hex(
            "qfex_secret_test_key",
            "c0ffee0123456789abcdef0123456789",
            1_760_545_414,
        );
        assert_eq!(
            sig,
            "96d74c1a1efcc201bc17cc823831bc3bda5dff2473b0bc91ae35cc3b1a5d2bf1"
        );
    }

    #[test]
    fn builds_ws_auth_and_rest_headers_with_optional_fields() {
        let creds = QfexCredentials::new(
            "qfex_pub_123",
            "qfex_secret_test_key",
            Some("acct-uuid".to_string()),
            Some("builder-uuid".to_string()),
        );
        let msg = build_ws_auth_message(&creds, "c0ffee0123456789abcdef0123456789", 1_760_545_414);
        assert_eq!(msg["type"], "auth");
        assert_eq!(msg["params"]["hmac"]["public_key"], "qfex_pub_123");
        assert_eq!(msg["params"]["hmac"]["unix_ts"], 1_760_545_414);
        assert_eq!(
            msg["params"]["hmac"]["signature"],
            "96d74c1a1efcc201bc17cc823831bc3bda5dff2473b0bc91ae35cc3b1a5d2bf1"
        );
        assert_eq!(msg["params"]["account_id"], "acct-uuid");
        assert_eq!(msg["params"]["builder_code"], "builder-uuid");

        let headers =
            build_rest_auth_headers(&creds, "c0ffee0123456789abcdef0123456789", 1_760_545_414);
        assert_eq!(headers.len(), 5);
        assert!(headers.contains(&("x-qfex-requested-account-id", "acct-uuid".to_string())));

        let plain = QfexCredentials::new("qfex_pub_123", "qfex_secret_test_key", None, None);
        let plain_msg = build_ws_auth_message(&plain, "nonce1", 100);
        assert!(plain_msg["params"].get("account_id").is_none());
        assert!(plain_msg["params"].get("builder_code").is_none());
    }
}
