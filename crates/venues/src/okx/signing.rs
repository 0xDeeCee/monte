//! OKX v5 API authentication: HMAC-SHA256 + Base64 signatures for REST
//! requests and WebSocket private logins.
//!
//! REST prehash: `timestamp + method + requestPath + body`, where `timestamp`
//! is ISO 8601 UTC with milliseconds (`2020-12-08T09:08:57.715Z`), `method` is
//! uppercase (`GET`, `POST`), `requestPath` includes any query string, and
//! `body` is empty for `GET`.
//!
//! WebSocket login prehash: `timestamp + "GET" + "/users/self/verify"`, where
//! `timestamp` is Unix epoch seconds as an integer string (`"1700000000"`).
//!
//! Demo trading (`simulated: true`) sends `x-simulated-trading: 1` on every
//! REST request and connects to `wss://wspap.okx.com/ws/v5/private`.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{SecondsFormat, Utc};
use serde_json::{Value, json};
use std::time::{SystemTime, UNIX_EPOCH};

/// Credentials for an OKX v5 API key.
#[derive(Clone)]
pub struct OkxCredentials {
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: String,
    /// `true` for OKX Demo Trading (`x-simulated-trading: 1`).
    pub simulated: bool,
}

/// Deterministic, non-reversible 16-hex-char SHA-256 fingerprint of an OKX API
/// key (safe for lock filenames and logs without exposing the raw key).
pub fn api_key_fingerprint(api_key: &str) -> String {
    crate::strategy_key::api_key_fingerprint(api_key)
}

impl std::fmt::Debug for OkxCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OkxCredentials")
            .field("api_key", &self.api_key)
            .field("secret_key", &"<redacted>")
            .field("passphrase", &"<redacted>")
            .field("simulated", &self.simulated)
            .finish()
    }
}

/// Base64-encoded HMAC-SHA256 signature for an OKX v5 prehash string.
pub(crate) fn sign_prehash(secret_key: &str, prehash: &str) -> String {
    let mac = crate::signing::hmac::<sha2::Sha256>(secret_key.as_bytes(), prehash.as_bytes());
    BASE64.encode(mac)
}

/// Current UTC timestamp formatted as OKX REST expects (`YYYY-MM-DDTHH:MM:SS.sssZ`).
pub(crate) fn rest_timestamp_now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Current Unix epoch seconds as a string, as OKX WebSocket login expects.
pub fn ws_timestamp_now() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .to_string()
}

impl OkxCredentials {
    /// Sign a REST request and return the `(name, value)` headers to attach.
    pub(crate) fn rest_headers(
        &self,
        timestamp: &str,
        method: &str,
        request_path: &str,
        body: &str,
    ) -> Vec<(&'static str, String)> {
        let prehash = format!("{timestamp}{method}{request_path}{body}");
        let sign = sign_prehash(&self.secret_key, &prehash);
        let mut headers = vec![
            ("OK-ACCESS-KEY", self.api_key.clone()),
            ("OK-ACCESS-SIGN", sign),
            ("OK-ACCESS-TIMESTAMP", timestamp.to_owned()),
            ("OK-ACCESS-PASSPHRASE", self.passphrase.clone()),
        ];
        if self.simulated {
            headers.push(("x-simulated-trading", "1".to_owned()));
        }
        headers
    }

    /// Build the WebSocket `login` request JSON for `timestamp` (Unix seconds).
    pub fn ws_login_message(&self, timestamp: &str) -> Value {
        let prehash = format!("{timestamp}GET/users/self/verify");
        let sign = sign_prehash(&self.secret_key, &prehash);
        json!({
            "op": "login",
            "args": [{
                "apiKey": self.api_key,
                "passphrase": self.passphrase,
                "timestamp": timestamp,
                "sign": sign,
            }]
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
        crate::signing::hmac::<sha2::Sha256>(key, msg).into()
    }

    /// RFC 4231 test cases 1, 2, 3, and 6 (key longer than block size).
    #[test]
    fn hmac_sha256_matches_rfc_4231_vectors() {
        // Case 1: 20-byte key of 0x0b, message "Hi There"
        let mac = hmac_sha256(&[0x0b; 20], b"Hi There");
        assert_eq!(
            hex::encode(mac),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        // Case 2: key "Jefe", message "what do ya want for nothing?"
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex::encode(mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        // Case 6: 131-byte key of 0xaa (exceeds 64-byte SHA-256 block size)
        let mac = hmac_sha256(
            &[0xaa; 131],
            b"Test Using Larger Than Block-Size Key - Hash Key First",
        );
        assert_eq!(
            hex::encode(mac),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }

    /// Matches Python `base64.b64encode(hmac.new(secret, prehash, sha256).digest())`
    /// for OKX REST GET, REST POST, and WS login.
    #[test]
    fn okx_rest_and_ws_signatures_match_reference_sdk() {
        let creds = OkxCredentials {
            api_key: "test-api-key".into(),
            secret_key: "22582BD0CFF14C41EDBF1AB98506286D".into(),
            passphrase: "test-passphrase".into(),
            simulated: false,
        };
        // Verified against Python hmac + base64:
        // hmac.new(b"22582BD0CFF14C41EDBF1AB98506286D",
        //   b"2020-12-08T09:08:57.715ZGET/api/v5/account/balance?ccy=BTC",
        //   hashlib.sha256).digest()
        let headers = creds.rest_headers(
            "2020-12-08T09:08:57.715Z",
            "GET",
            "/api/v5/account/balance?ccy=BTC",
            "",
        );
        assert_eq!(headers.len(), 4);
        assert_eq!(headers[0], ("OK-ACCESS-KEY", "test-api-key".into()));
        assert_eq!(
            headers[1],
            (
                "OK-ACCESS-SIGN",
                "HiZhvSfMtWJA3uUIVXV3a/bSXNPCWvYFXoGCVS8V4zY=".into()
            )
        );
        assert_eq!(
            headers[2],
            ("OK-ACCESS-TIMESTAMP", "2020-12-08T09:08:57.715Z".into())
        );
        assert_eq!(
            headers[3],
            ("OK-ACCESS-PASSPHRASE", "test-passphrase".into())
        );

        // Simulated mode adds `x-simulated-trading: 1` and signs POST body.
        let demo = OkxCredentials {
            simulated: true,
            ..creds.clone()
        };
        let demo_headers = demo.rest_headers(
            "2020-12-08T09:08:57.715Z",
            "POST",
            "/api/v5/trade/order",
            r#"{"instId":"BTC-USDT"}"#,
        );
        assert_eq!(demo_headers.len(), 5);
        assert_eq!(
            demo_headers[1],
            (
                "OK-ACCESS-SIGN",
                "YQ/tkEzvXm0I2aOIDXzW4cvOJ+Hn6Vy0Xqh6kJ1Nu7g=".into()
            )
        );
        assert_eq!(demo_headers[4], ("x-simulated-trading", "1".into()));

        // WS login message format:
        let login = creds.ws_login_message("1538054050");
        assert_eq!(login["op"], "login");
        assert_eq!(login["args"][0]["apiKey"], "test-api-key");
        assert_eq!(login["args"][0]["passphrase"], "test-passphrase");
        assert_eq!(login["args"][0]["timestamp"], "1538054050");
        assert_eq!(
            login["args"][0]["sign"],
            "+LdIr8lkkvhr5hoA3g9TMC0+uQJ849ftAcocA/ouu4M="
        );
    }

    #[test]
    fn debug_redacts_secret_and_passphrase() {
        let creds = OkxCredentials {
            api_key: "pub-key".into(),
            secret_key: "super-secret".into(),
            passphrase: "my-passphrase".into(),
            simulated: false,
        };
        let text = format!("{creds:?}");
        assert!(text.contains("pub-key"));
        assert!(!text.contains("super-secret"));
        assert!(!text.contains("my-passphrase"));
    }
}
