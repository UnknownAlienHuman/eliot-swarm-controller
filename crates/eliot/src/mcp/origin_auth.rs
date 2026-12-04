//! Cloudflare application-assertion verification at the HTTP origin.
//! Managed OAuth's opaque Authorization token is never interpreted as a JWT.
//! jsonwebtoken (MIT) supplies signature and claim verification;
//! no cryptographic or OAuth implementation is copied here.
use axum::http::{HeaderMap, Method, StatusCode};
use eliot_core::{RemoteCallContext, RemoteIdentity};
use eliot_plugin::sync::LockExt;
use jsonwebtoken::{
    Algorithm, DecodingKey, Validation, decode, decode_header,
    errors::ErrorKind,
    jwk::{JwkSet, KeyAlgorithm, PublicKeyUse},
};
use rmcp::transport::streamable_http_server::session::{
    SessionManager, local::LocalSessionManager,
};
use serde::Deserialize;
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
    time::timeout,
};

const MAX_ASSERTION_BYTES: usize = 16 * 1024;
const MAX_JWKS_BYTES: usize = 256 * 1024;
const KEY_REFRESH_TIMEOUT: Duration = Duration::from_secs(10);
const REJECTION_LOG_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub(super) enum Rejection {
    AssertionHeader,
    InvalidAssertion,
    UnsupportedPrincipal,
    KeyUnavailable,
    KeyUnknown,
    BadSignature,
    Expired,
    NotYetValid,
    AudienceMismatch,
    IssuerMismatch,
    InvalidSession,
    SessionUnavailable,
    SessionNotFound,
    SessionForbidden,
    InvalidSessionResponse,
    RateLimited,
}

impl Rejection {
    pub fn status(self) -> StatusCode {
        match self {
            Self::KeyUnavailable | Self::SessionUnavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::SessionNotFound => StatusCode::NOT_FOUND,
            Self::RateLimited => StatusCode::TOO_MANY_REQUESTS,
            Self::InvalidSessionResponse => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::UNAUTHORIZED,
        }
    }

    fn code(self) -> &'static str {
        match self {
            Self::AssertionHeader => "assertion_header",
            Self::InvalidAssertion => "invalid_assertion",
            Self::UnsupportedPrincipal => "unsupported_principal",
            Self::KeyUnavailable => "key_unavailable",
            Self::KeyUnknown => "key_unknown",
            Self::BadSignature => "bad_signature",
            Self::Expired => "expired",
            Self::NotYetValid => "not_yet_valid",
            Self::AudienceMismatch => "audience_mismatch",
            Self::IssuerMismatch => "issuer_mismatch",
            Self::InvalidSession => "invalid_session",
            Self::SessionUnavailable => "session_unavailable",
            Self::SessionNotFound => "session_not_found",
            Self::SessionForbidden => "session_forbidden",
            Self::InvalidSessionResponse => "invalid_session_response",
            Self::RateLimited => "rate_limited",
        }
    }
}

#[derive(Deserialize)]
struct Claims {
    iss: String,
    aud: Audience,
    sub: String,
    exp: u64,
    nbf: u64,
    #[serde(rename = "type")]
    token_type: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Audience {
    One(String),
    Many(Vec<String>),
}

impl Audience {
    fn contains(&self, expected: &str) -> bool {
        match self {
            Self::One(value) => value == expected,
            Self::Many(values) => values.iter().any(|value| value == expected),
        }
    }
}

struct Keys {
    set: JwkSet,
    valid_until: Instant,
    retry_after: Instant,
    last_refresh_failed: bool,
}

struct Session {
    identity: (String, String),
    connection_id: String,
    lease: Arc<SessionLease>,
    slot: Arc<SessionSlot>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.slot.release();
        self.lease.close();
    }
}

/// Reservation is released by the actual SDK handler lifetime, even when an
/// auth binding or an in-flight request still holds an Arc to this reservation.
pub(super) struct SessionSlot(StdMutex<Option<OwnedSemaphorePermit>>);

impl SessionSlot {
    fn release(&self) {
        drop(self.0.lock_recover().take());
    }
}

#[derive(Default)]
pub(super) struct SessionLifetime {
    binding: StdMutex<Option<(Arc<SessionSlot>, Arc<SessionLease>)>>,
}

impl SessionLifetime {
    pub fn bind(&self, verified: &VerifiedRequest) -> Result<(), StatusCode> {
        let mut binding = self.binding.lock_recover();
        match (&*binding, &verified.slot) {
            (None, Some(slot)) => {
                *binding = Some((slot.clone(), verified.lease.clone()));
                Ok(())
            }
            (Some((slot, lease)), candidate)
                if Arc::ptr_eq(lease, &verified.lease)
                    && candidate
                        .as_ref()
                        .is_none_or(|candidate| Arc::ptr_eq(slot, candidate)) =>
            {
                Ok(())
            }
            _ => Err(StatusCode::UNAUTHORIZED),
        }
    }
}

impl Drop for SessionLifetime {
    fn drop(&mut self) {
        if let Some((slot, lease)) = self.binding.lock_recover().take() {
            slot.release();
            lease.close();
        }
    }
}

pub(super) struct OriginAuth {
    hostname: String,
    issuer: String,
    audience: String,
    jwks_cache_max: Duration,
    refresh_backoff: Duration,
    request_per_minute: u32,
    request_burst: u32,
    body_limit_bytes: usize,
    request_tokens: StdMutex<(f64, Instant)>,
    client: reqwest::Client,
    keys: Mutex<Keys>,
    key_refresh: Mutex<()>,
    rejection_logs: StdMutex<HashMap<Rejection, Instant>>,
    sessions: Mutex<HashMap<String, Session>>,
    slots: Arc<Semaphore>,
    sdk_sessions: Arc<LocalSessionManager>,
}

/// Only nonsecret, verified identity is propagated through SDK extensions.
#[derive(Clone)]
pub(super) struct VerifiedRequest {
    pub context: RemoteCallContext,
    pub lease: Arc<SessionLease>,
    pub request_deadline: Instant,
    slot: Option<Arc<SessionSlot>>,
}

/// A verified session lease can be renewed only by a later verified
/// assertion. None means the SDK session is closed.
pub(super) struct SessionLease {
    expiry: StdMutex<Option<LeaseAuthorization>>,
}

#[derive(Clone, Copy)]
pub(super) struct LeaseAuthorization {
    pub expires_at: u64,
    pub deadline: Instant,
    pub expired: bool,
}

impl SessionLease {
    fn new(expires_at: u64, deadline: Instant) -> Self {
        Self {
            expiry: StdMutex::new(Some(LeaseAuthorization {
                expires_at,
                deadline,
                expired: false,
            })),
        }
    }

    fn extend(&self, expires_at: u64, deadline: Instant) {
        let mut current = self.expiry.lock_recover();
        if let Some(current) = &mut *current
            && expires_at > current.expires_at
        {
            current.expires_at = expires_at;
            current.deadline = current.deadline.max(deadline);
            current.expired = false;
        }
    }

    pub fn current_authorization(&self) -> Option<LeaseAuthorization> {
        // Expiry is sticky: a later wall-clock rollback cannot revive this
        // authorization. Only extend(), after verified renewal, can rearm it.
        let mut current = self.expiry.lock_recover();
        if let Some(current) = &mut *current
            && !current.expired
            && (Instant::now() >= current.deadline || now_seconds() >= current.expires_at)
        {
            current.expired = true;
        }
        *current
    }

    fn close(&self) {
        *self.expiry.lock_recover() = None;
    }
}

pub(super) fn now_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn cache_control_max_age(value: &str) -> Option<u64> {
    value.split(',').find_map(|directive| {
        let (name, value) = directive.trim().split_once('=')?;
        name.eq_ignore_ascii_case("max-age")
            .then(|| value.trim().trim_matches('"').parse::<u64>().ok())
            .flatten()
    })
}

fn cache_control_disables_storage(value: &str) -> bool {
    value.split(',').any(|directive| {
        let name = directive
            .trim()
            .split_once('=')
            .map_or(directive.trim(), |(name, _)| name.trim());
        name.eq_ignore_ascii_case("no-cache") || name.eq_ignore_ascii_case("no-store")
    })
}

impl OriginAuth {
    pub fn load(data_dir: &Path, sdk_sessions: Arc<LocalSessionManager>) -> Result<Self, String> {
        let settings = eliot_daemon::load_cloud_origin_config(data_dir).map_err(|error| {
            format!(
                "remote MCP origin configuration unavailable ({})",
                error.code
            )
        })?;
        let session_limit = usize::try_from(settings.session_limit)
            .map_err(|_| "origin session limit is invalid")?;
        let body_limit_bytes = usize::try_from(settings.body_limit_kib)
            .ok()
            .and_then(|kib| kib.checked_mul(1024))
            .filter(|bytes| *bytes > 0 && *bytes <= eliot_client::MAX_RPC_FRAME_BYTES)
            .ok_or("origin request body limit is invalid")?;
        let request_burst = settings.request_burst;
        let now = Instant::now();
        let client = reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| "origin verifier HTTP client unavailable")?;
        let auth = Self {
            hostname: settings.hostname,
            issuer: settings.issuer,
            audience: settings.audience,
            jwks_cache_max: Duration::from_secs(u64::from(settings.jwks_cache_max_s)),
            refresh_backoff: Duration::from_secs(u64::from(settings.jwks_refresh_min_s)),
            request_per_minute: settings.request_per_min,
            request_burst,
            body_limit_bytes,
            request_tokens: StdMutex::new((f64::from(request_burst), now)),
            client,
            key_refresh: Mutex::new(()),
            rejection_logs: StdMutex::default(),
            keys: Mutex::new(Keys {
                set: JwkSet { keys: Vec::new() },
                valid_until: now,
                retry_after: now,
                last_refresh_failed: false,
            }),
            sessions: Mutex::new(HashMap::new()),
            slots: Arc::new(Semaphore::new(session_limit)),
            sdk_sessions,
        };
        Ok(auth)
    }

    pub fn body_limit_bytes(&self) -> usize {
        self.body_limit_bytes
    }

    pub fn public_hostname(&self) -> &str {
        &self.hostname
    }

    fn admit_request(&self) -> Result<(), Rejection> {
        let mut bucket = self.request_tokens.lock_recover();
        let now = Instant::now();
        let elapsed = now.duration_since(bucket.1).as_secs_f64();
        let refill_per_second = f64::from(self.request_per_minute) / 60.0;
        bucket.0 = (bucket.0 + elapsed * refill_per_second).min(f64::from(self.request_burst));
        bucket.1 = now;
        if bucket.0 < 1.0 {
            return Err(Rejection::RateLimited);
        }
        bucket.0 -= 1.0;
        Ok(())
    }

    pub fn log_rejection(&self, rejection: Rejection, ray: Option<&str>, call_id: Option<&str>) {
        {
            let mut logged = self.rejection_logs.lock_recover();
            let now = Instant::now();
            if logged
                .get(&rejection)
                .is_some_and(|last| now.duration_since(*last) < REJECTION_LOG_INTERVAL)
            {
                return;
            }
            logged.insert(rejection, now);
        }
        eliot_daemon::log_origin_rejection(
            rejection.status().as_u16(),
            rejection.code(),
            ray,
            call_id,
        );
    }

    async fn fetch_keys(&self) -> Result<(JwkSet, Duration), Rejection> {
        // Never derive a URL from an unverified JWT's iss/jku/x5u/kid.
        let mut response = self
            .client
            .get(format!("{}/cdn-cgi/access/certs", self.issuer))
            .send()
            .await
            .map_err(|_| Rejection::KeyUnavailable)?;
        if !response.status().is_success() {
            return Err(Rejection::KeyUnavailable);
        }
        let cache_control = response
            .headers()
            .get(reqwest::header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok());
        let max_age = cache_control
            .and_then(cache_control_max_age)
            .unwrap_or(self.jwks_cache_max.as_secs());
        let age = response
            .headers()
            .get(reqwest::header::AGE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        let cache_ttl = if cache_control.is_some_and(cache_control_disables_storage) {
            Duration::ZERO
        } else {
            Duration::from_secs(max_age.saturating_sub(age)).min(self.jwks_cache_max)
        };
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| Rejection::KeyUnavailable)?
        {
            if bytes.len().saturating_add(chunk.len()) > MAX_JWKS_BYTES {
                return Err(Rejection::KeyUnavailable);
            }
            bytes.extend_from_slice(&chunk);
        }
        let set: JwkSet = serde_json::from_slice(&bytes).map_err(|_| Rejection::KeyUnavailable)?;
        if set.keys.is_empty() || set.keys.len() > 32 {
            return Err(Rejection::KeyUnavailable);
        }
        Ok((set, cache_ttl))
    }

    async fn refresh_for_key(&self, kid: &str) -> Result<DecodingKey, Rejection> {
        timeout(KEY_REFRESH_TIMEOUT, async {
            let _refresh = self.key_refresh.lock().await;
            {
                let keys = self.keys.lock().await;
                let now = Instant::now();
                if now < keys.valid_until {
                    if let Some(key) = keys.set.find(kid) {
                        return Self::decoding_key(key);
                    }
                    if now < keys.retry_after {
                        return Err(if keys.last_refresh_failed {
                            Rejection::KeyUnavailable
                        } else {
                            Rejection::KeyUnknown
                        });
                    }
                }
                if now >= keys.valid_until && now < keys.retry_after {
                    return Err(Rejection::KeyUnavailable);
                }
            }
            // The cache lock is released before the bounded network refresh.
            self.fetch_and_cache_keys(kid).await
        })
        .await
        .map_err(|_| Rejection::KeyUnavailable)?
    }

    async fn fetch_and_cache_keys(&self, kid: &str) -> Result<DecodingKey, Rejection> {
        {
            let mut keys = self.keys.lock().await;
            keys.retry_after = Instant::now() + self.refresh_backoff;
            // The outer timeout can cancel this future before fetching returns.
            // Only a completed fetch can establish that a missing key is unknown.
            keys.last_refresh_failed = true;
        }
        let (set, cache_ttl) = self.fetch_keys().await?;
        let key = set.find(kid).map(Self::decoding_key).transpose();
        let mut keys = self.keys.lock().await;
        keys.last_refresh_failed = false;
        let key = key?;
        if cache_ttl.is_zero() {
            keys.set = JwkSet { keys: Vec::new() };
            keys.valid_until = Instant::now();
        } else {
            keys.set = set;
            keys.valid_until = Instant::now() + cache_ttl;
        }
        key.ok_or(Rejection::KeyUnknown)
    }

    fn decoding_key(jwk: &jsonwebtoken::jwk::Jwk) -> Result<DecodingKey, Rejection> {
        if jwk.common.key_algorithm != Some(KeyAlgorithm::RS256)
            || jwk.common.public_key_use != Some(PublicKeyUse::Signature)
        {
            return Err(Rejection::InvalidAssertion);
        }
        DecodingKey::from_jwk(jwk).map_err(|_| Rejection::KeyUnavailable)
    }

    async fn verify(&self, assertion: &str) -> Result<(Claims, String), Rejection> {
        if assertion.is_empty() || assertion.len() > MAX_ASSERTION_BYTES {
            return Err(Rejection::InvalidAssertion);
        }
        let header = decode_header(assertion).map_err(|_| Rejection::InvalidAssertion)?;
        if header.alg != Algorithm::RS256 {
            return Err(Rejection::InvalidAssertion);
        }
        let kid = header
            .kid
            .filter(|s| !s.is_empty() && s.len() <= 256)
            .ok_or(Rejection::InvalidAssertion)?;
        let key = {
            let keys = self.keys.lock().await;
            if Instant::now() < keys.valid_until {
                keys.set.find(&kid).map(Self::decoding_key).transpose()?
            } else {
                None
            }
        };
        let key = match key {
            Some(key) => key,
            None => self.refresh_for_key(&kid).await?,
        };
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[&self.issuer]);
        validation.validate_aud = false;
        validation.set_required_spec_claims(&["iss", "aud", "sub", "exp", "nbf"]);
        validation.validate_nbf = true;
        validation.leeway = 0;
        let claims = decode::<Claims>(assertion, &key, &validation)
            .map_err(|error| match error.kind() {
                ErrorKind::InvalidSignature => Rejection::BadSignature,
                ErrorKind::ExpiredSignature => Rejection::Expired,
                ErrorKind::ImmatureSignature => Rejection::NotYetValid,
                ErrorKind::InvalidIssuer => Rejection::IssuerMismatch,
                _ => Rejection::InvalidAssertion,
            })?
            .claims;
        if claims.sub.trim().is_empty() {
            return Err(Rejection::UnsupportedPrincipal);
        }
        if claims.sub.len() > 512
            || claims.sub.chars().any(char::is_control)
            || claims.token_type != "app"
        {
            return Err(Rejection::InvalidAssertion);
        }
        if claims.iss != self.issuer {
            return Err(Rejection::IssuerMismatch);
        }
        let now = now_seconds();
        if claims.exp <= now {
            return Err(Rejection::Expired);
        }
        if claims.nbf > now {
            return Err(Rejection::NotYetValid);
        }
        if !claims.aud.contains(&self.audience) {
            return Err(Rejection::AudienceMismatch);
        }
        Ok((claims, self.audience.clone()))
    }

    pub async fn authenticate(
        &self,
        headers: &mut HeaderMap,
        method: &Method,
    ) -> Result<VerifiedRequest, Rejection> {
        self.admit_request()?;
        let values = headers
            .get_all("cf-access-jwt-assertion")
            .iter()
            .collect::<Vec<_>>();
        if values.len() != 1 {
            return Err(Rejection::AssertionHeader);
        }
        let assertion = values[0].to_str().map_err(|_| Rejection::AssertionHeader)?;
        let (claims, audience) = self.verify(assertion).await?;
        let observed_at = Instant::now();
        let epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Rejection::InvalidAssertion)?;
        let remaining = Duration::from_secs(claims.exp)
            .checked_sub(epoch)
            .ok_or(Rejection::Expired)?;
        let deadline = observed_at
            .checked_add(remaining)
            .ok_or(Rejection::InvalidAssertion)?;
        let identity = RemoteIdentity {
            issuer: self.issuer.clone(),
            audience,
            subject: claims.sub,
        };
        let session_id = headers
            .get("mcp-session-id")
            .map(|v| v.to_str().map(str::to_owned))
            .transpose()
            .map_err(|_| Rejection::InvalidSession)?;
        if headers.get_all("mcp-session-id").iter().count() > 1 {
            return Err(Rejection::InvalidSession);
        }
        let (connection_id, lease, slot) = if let Some(id) = &session_id {
            let mut sessions = self.sessions.lock().await;
            if !self
                .sdk_sessions
                .has_session(&id.clone().into())
                .await
                .map_err(|_| Rejection::SessionUnavailable)?
            {
                drop(sessions.remove(id));
                return Err(Rejection::SessionNotFound);
            }
            let session = sessions.get_mut(id).ok_or(Rejection::SessionNotFound)?;
            if session.identity != (identity.issuer.clone(), identity.subject.clone()) {
                return Err(Rejection::SessionForbidden);
            }
            if session.lease.current_authorization().is_none() {
                return Err(Rejection::SessionNotFound);
            }
            session.lease.extend(claims.exp, deadline);
            (session.connection_id.clone(), session.lease.clone(), None)
        } else {
            if method != Method::POST {
                return Err(Rejection::InvalidSession);
            }
            // Reclaim a bounded batch before taking a new-session permit.
            // Otherwise a full set of abandoned expired sessions cannot GC.
            self.reap_expired_sessions().await;
            let slot = self
                .slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| Rejection::SessionUnavailable)?;
            (
                ulid::Ulid::generate().to_string(),
                Arc::new(SessionLease::new(claims.exp, deadline)),
                Some(Arc::new(SessionSlot(StdMutex::new(Some(slot))))),
            )
        };
        // SDK request Parts must never retain bearer material.
        for name in [
            "cf-access-jwt-assertion",
            "authorization",
            "proxy-authorization",
            "cookie",
            "cf-access-client-id",
            "cf-access-client-secret",
            "cf-access-token",
        ] {
            headers.remove(name);
        }
        let context = RemoteCallContext {
            identity,
            connection_id,
            session_id,
            call_id: ulid::Ulid::generate().to_string(),
            mcp_request_id: None,
            expires_at: claims.exp,
        };
        context.validate().map_err(|_| Rejection::InvalidSession)?;
        // Refresh the addressed session before reaping, so a valid renewed
        // assertion can continue its existing SDK session after the old expiry.
        if context.session_id.is_some() {
            self.reap_expired_sessions().await;
        }
        Ok(VerifiedRequest {
            context,
            lease,
            request_deadline: deadline,
            slot,
        })
    }

    // Reap through the SDK's own session lifecycle, not just the auth binding.
    // Work is bounded per authenticated request; no background registry/driver.
    async fn reap_expired_sessions(&self) {
        let expired = {
            let sessions = self.sessions.lock().await;
            // This is the actual pinned SDK manager's public session map;
            // its worker removes idle/dead sessions via close_session.
            let sdk = self.sdk_sessions.sessions.read().await;
            sessions
                .iter()
                .filter(|(id, session)| {
                    !sdk.contains_key(id.as_str())
                        || session
                            .lease
                            .current_authorization()
                            .is_none_or(|authorization| authorization.expired)
                })
                .take(64)
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>()
        };
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            for id in expired {
                // Serialize closure with refresh and recheck the live lease:
                // a previously captured expiry cannot close a renewed session.
                let mut sessions = self.sessions.lock().await;
                let Some(session) = sessions.get(&id) else {
                    continue;
                };
                let sdk_closed = matches!(
                    self.sdk_sessions.has_session(&id.clone().into()).await,
                    Ok(false)
                );
                if !sdk_closed
                    && session
                        .lease
                        .current_authorization()
                        .is_some_and(|authorization| !authorization.expired)
                {
                    continue;
                }
                session.lease.close();
                if self
                    .sdk_sessions
                    .close_session(&id.clone().into())
                    .await
                    .is_ok()
                {
                    drop(sessions.remove(&id));
                }
            }
        })
        .await;
    }

    pub async fn finish(
        &self,
        request: &VerifiedRequest,
        method: &Method,
        status: StatusCode,
        headers: &HeaderMap,
    ) -> Result<(), Rejection> {
        let mut sessions = self.sessions.lock().await;
        if let Some(id) = &request.context.session_id
            && matches!(
                self.sdk_sessions.has_session(&id.clone().into()).await,
                Ok(false)
            )
        {
            drop(sessions.remove(id));
        }
        if method == Method::DELETE && status.is_success() {
            if let Some(id) = &request.context.session_id
                && let Some(session) = sessions.remove(id)
            {
                session.lease.close();
            }
        } else if status.is_success()
            && request.context.session_id.is_none()
            && let Some(id) = headers.get("mcp-session-id")
        {
            let id = id.to_str().map_err(|_| Rejection::InvalidSessionResponse)?;
            if id.len() > 256 {
                return Err(Rejection::InvalidSessionResponse);
            }
            if request.lease.current_authorization().is_none()
                || !self
                    .sdk_sessions
                    .has_session(&id.to_owned().into())
                    .await
                    .map_err(|_| Rejection::SessionUnavailable)?
            {
                return Err(Rejection::SessionNotFound);
            }
            let slot = request
                .slot
                .clone()
                .ok_or(Rejection::InvalidSessionResponse)?;
            sessions.insert(
                id.to_owned(),
                Session {
                    identity: (
                        request.context.identity.issuer.clone(),
                        request.context.identity.subject.clone(),
                    ),
                    connection_id: request.context.connection_id.clone(),
                    lease: request.lease.clone(),
                    slot,
                },
            );
        }
        Ok(())
    }
}
