use std::time::{SystemTime, UNIX_EPOCH};

use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, encode};
use relay_core::{Error, Result, StreamCursor, Tenant};
use serde::{Deserialize, Serialize};

const ISSUER: &str = "relaydb";
const ACCESS: &str = "relaydb-access";
const RESUME: &str = "relaydb-resume";
const TOKEN_LIFETIME: u64 = 300;
const TOKEN_SIZE: usize = 4096;

#[derive(Clone)]
pub(crate) struct Signer([u8; 32]);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Claims {
    iss: String,
    aud: String,
    sub: String,
    exp: u64,
    resume: Option<Resume>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Resume {
    pub consumer: String,
    pub filter: String,
    pub cursor: StreamCursor,
    pub nonce: String,
}

pub(crate) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

impl Signer {
    pub fn new(key: [u8; 32]) -> Self {
        Self(key)
    }

    pub fn access(&self, tenant: &Tenant<'_>) -> Result<(String, u64)> {
        self.issue(ACCESS, tenant, None)
    }

    pub fn resume(&self, tenant: &Tenant<'_>, payload: Resume) -> Result<(String, u64)> {
        self.issue(RESUME, tenant, Some(payload))
    }

    fn issue(
        &self,
        audience: &str,
        tenant: &Tenant<'_>,
        resume: Option<Resume>,
    ) -> Result<(String, u64)> {
        tenant.check_live()?;
        let until = now() + TOKEN_LIFETIME;
        let exp = tenant
            .credential_expires_at()
            .map_or(until, |expiry| expiry.min(until));
        let claims = Claims {
            iss: ISSUER.into(),
            aud: audience.into(),
            sub: tenant.credential_id().into(),
            exp,
            resume,
        };
        let key =
            EncodingKey::from_secret(&self.0).map_err(|error| Error::Storage(Box::new(error)))?;
        let token = encode(&Header::new(Algorithm::HS256), &claims, &key)
            .map_err(|error| Error::Storage(Box::new(error)))?;
        Ok((token, exp))
    }

    pub fn verify_access(&self, token: &str) -> Result<(String, u64)> {
        let claims = self.verify(ACCESS, token)?;
        if claims.resume.is_some() {
            return Err(Error::Unauthorized);
        }
        Ok((claims.sub, claims.exp))
    }

    pub fn verify_resume(
        &self,
        token: &str,
        tenant: &Tenant<'_>,
        consumer: &str,
        filter: &str,
    ) -> Result<Resume> {
        let claims = self.verify(RESUME, token)?;
        let resume = claims.resume.ok_or(Error::Unauthorized)?;
        if claims.sub != tenant.credential_id()
            || resume.consumer != consumer
            || resume.filter != filter
        {
            return Err(Error::Unauthorized);
        }
        Ok(resume)
    }

    fn verify(&self, audience: &str, token: &str) -> Result<Claims> {
        if token.len() > TOKEN_SIZE {
            return Err(Error::Unauthorized);
        }
        let mut validation = Validation::new(Algorithm::HS256);
        validation.leeway = 0;
        validation.set_audience(&[audience]);
        validation.set_issuer(&[ISSUER]);
        validation.set_required_spec_claims(&["iss", "aud", "sub", "exp"]);
        let key = DecodingKey::from_secret(&self.0).map_err(|_| Error::Unauthorized)?;
        decode::<Claims>(token, &key, &validation)
            .map(|token| token.claims)
            .map_err(|_| Error::Unauthorized)
    }
}
