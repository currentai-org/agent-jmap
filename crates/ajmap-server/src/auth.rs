//! Pluggable multi-tenant authentication (Bearer static tokens + HS256 JWT).

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::Utc;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::HashMap;
use std::sync::Arc;

use crate::config::StaticAccountSpec;

type HmacSha256 = Hmac<Sha256>;

/// Authenticated caller identity scoped to a specific JMAP `accountId`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedIdentity {
    pub account_id: String,
    pub username: String,
    pub read_only: bool,
}

/// Pluggable authentication provider mapping a Bearer token to an [`AuthenticatedIdentity`].
pub trait AuthProvider: Send + Sync {
    fn authenticate(&self, bearer_token: &str) -> Option<AuthenticatedIdentity>;
}

/// Static token map authenticator (useful for local daemons, self-hosted installs, and tests).
#[derive(Debug, Clone, Default)]
pub struct StaticTokenAuth {
    tokens: HashMap<String, AuthenticatedIdentity>,
}

impl StaticTokenAuth {
    pub fn new(specs: HashMap<String, StaticAccountSpec>) -> Self {
        let tokens = specs
            .into_iter()
            .map(|(tok, spec)| {
                (
                    tok,
                    AuthenticatedIdentity {
                        account_id: spec.account_id,
                        username: spec.username,
                        read_only: spec.read_only,
                    },
                )
            })
            .collect();
        Self { tokens }
    }

    pub fn insert(&mut self, token: impl Into<String>, identity: AuthenticatedIdentity) {
        self.tokens.insert(token.into(), identity);
    }
}

impl AuthProvider for StaticTokenAuth {
    fn authenticate(&self, bearer_token: &str) -> Option<AuthenticatedIdentity> {
        self.tokens.get(bearer_token).cloned()
    }
}

/// Standard HS256 JWT claims accepted by [`JwtHs256Auth`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwtClaims {
    pub sub: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exp: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct JwtHeader {
    alg: String,
}

/// Stateless HS256 JWT authenticator verifying HMAC-SHA256 signatures and `exp` claims.
#[derive(Debug, Clone)]
pub struct JwtHs256Auth {
    secret: Vec<u8>,
}

impl JwtHs256Auth {
    pub fn new(secret: impl Into<Vec<u8>>) -> Self {
        Self {
            secret: secret.into(),
        }
    }

    /// Mints a signed HS256 JWT for testing or local CLI tooling.
    pub fn mint(&self, claims: &JwtClaims) -> Result<String, serde_json::Error> {
        let header_json = r#"{"alg":"HS256","typ":"JWT"}"#;
        let payload_json = serde_json::to_string(claims)?;
        let header_b64 = URL_SAFE_NO_PAD.encode(header_json.as_bytes());
        let payload_b64 = URL_SAFE_NO_PAD.encode(payload_json.as_bytes());
        let signing_input = format!("{header_b64}.{payload_b64}");

        let mut mac =
            HmacSha256::new_from_slice(&self.secret).expect("HMAC accepts keys of any size");
        mac.update(signing_input.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        Ok(format!("{signing_input}.{sig_b64}"))
    }
}

impl AuthProvider for JwtHs256Auth {
    fn authenticate(&self, bearer_token: &str) -> Option<AuthenticatedIdentity> {
        let mut parts = bearer_token.split('.');
        let header_b64 = parts.next()?;
        let payload_b64 = parts.next()?;
        let sig_b64 = parts.next()?;
        if parts.next().is_some() {
            return None;
        }

        let header_bytes = URL_SAFE_NO_PAD.decode(header_b64).ok()?;
        let header: JwtHeader = serde_json::from_slice(&header_bytes).ok()?;
        if header.alg != "HS256" {
            return None;
        }

        let sig_bytes = URL_SAFE_NO_PAD.decode(sig_b64).ok()?;
        let signing_input = format!("{header_b64}.{payload_b64}");
        let mut mac = HmacSha256::new_from_slice(&self.secret).ok()?;
        mac.update(signing_input.as_bytes());
        mac.verify_slice(&sig_bytes).ok()?;

        let payload_bytes = URL_SAFE_NO_PAD.decode(payload_b64).ok()?;
        let claims: JwtClaims = serde_json::from_slice(&payload_bytes).ok()?;

        if let Some(exp) = claims.exp {
            if Utc::now().timestamp() >= exp {
                return None;
            }
        }

        let account_id = claims.account_id.unwrap_or_else(|| claims.sub.clone());
        let username = claims.username.unwrap_or_else(|| claims.sub.clone());

        Some(AuthenticatedIdentity {
            account_id,
            username,
            read_only: claims.read_only.unwrap_or(false),
        })
    }
}

/// Tries multiple [`AuthProvider`]s in order until one succeeds.
#[derive(Default)]
pub struct CompositeAuth {
    providers: Vec<Arc<dyn AuthProvider>>,
}

impl CompositeAuth {
    pub fn new(providers: Vec<Arc<dyn AuthProvider>>) -> Self {
        Self { providers }
    }
}

impl AuthProvider for CompositeAuth {
    fn authenticate(&self, bearer_token: &str) -> Option<AuthenticatedIdentity> {
        for provider in &self.providers {
            if let Some(id) = provider.authenticate(bearer_token) {
                return Some(id);
            }
        }
        None
    }
}

/// Extracts the Bearer token from an `Authorization` HTTP header value.
pub fn extract_bearer_token(header_val: &str) -> Option<&str> {
    let trimmed = header_val.trim();
    let (scheme, token) = trimmed.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") && !token.trim().is_empty() {
        Some(token.trim())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jwt_hs256_roundtrip_and_expiry() {
        let auth = JwtHs256Auth::new(b"super-secret-key");
        let valid_token = auth
            .mint(&JwtClaims {
                sub: "alice".to_string(),
                account_id: Some("acc_alice".to_string()),
                username: Some("alice@example.com".to_string()),
                read_only: Some(false),
                exp: Some(Utc::now().timestamp() + 3600),
            })
            .unwrap();

        let id = auth.authenticate(&valid_token).expect("valid token");
        assert_eq!(id.account_id, "acc_alice");
        assert_eq!(id.username, "alice@example.com");
        assert!(!id.read_only);

        // Tampered token fails
        let bad_token = format!("{valid_token}x");
        assert!(auth.authenticate(&bad_token).is_none());

        // Expired token fails
        let expired = auth
            .mint(&JwtClaims {
                sub: "alice".to_string(),
                account_id: None,
                username: None,
                read_only: None,
                exp: Some(Utc::now().timestamp() - 10),
            })
            .unwrap();
        assert!(auth.authenticate(&expired).is_none());
    }
}
