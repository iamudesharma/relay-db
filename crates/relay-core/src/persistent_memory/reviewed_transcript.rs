//! Versioned Voice Duplex post-call evidence, confined to one tenant partition.
use super::*;
use crate::agent_retention::now_ms;
use crate::events::JOB_NAMESPACE;

const SESSIONS: &str = "duplex_sessions";
const TRANSCRIPTS: &str = "duplex_transcripts";
const ARTIFACTS: &str = "duplex_postcall";
const MAX_PROPOSALS: usize = 8;

#[cfg(all(test, feature = "durable-workflows"))]
mod tests;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Hash, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewedTranscript {
    pub session_id: String,
    pub principal: String,
    pub voice_agent: String,
    pub transcript_id: String,
    pub transcript_version: i64,
    pub artifact_id: String,
    pub artifact_version: i64,
    pub proposal_id: String,
}

pub(super) struct Evidence {
    evidence: ReviewedTranscript,
    session_version: i64,
    transcript_at_ms: i64,
    proposal_projection: [u8; 32],
    job: Option<(String, String, i64)>,
}

fn projection_digest(values: impl Serialize) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    serde_json::to_writer(&mut digest, &values)?;
    Ok(digest.finalize().into())
}

impl ReviewedTranscript {
    pub(super) fn validate(&self) -> Result<()> {
        for name in [
            &self.session_id,
            &self.principal,
            &self.voice_agent,
            &self.transcript_id,
            &self.artifact_id,
            &self.proposal_id,
        ] {
            validate_name(name)?;
        }
        if self.transcript_version <= 0
            || self.artifact_version <= 0
            || self.proposal_id.len() != 64
            || !self
                .proposal_id
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(Error::Invalid(
                "invalid reviewed transcript proposal or revisions",
            ));
        }
        Ok(())
    }

    pub(super) fn allowed(&self, tenant: &Tenant<'_>, collection: &str) -> bool {
        if ![SESSIONS, TRANSCRIPTS, ARTIFACTS]
            .into_iter()
            .all(|collection| tenant.authorize(false, Some(collection)).is_ok())
        {
            return false;
        }
        let Some(hash) = collection.strip_prefix("duplex_mem_") else {
            return false;
        };
        let mut digest = Sha256::new();
        for part in [tenant.id(), &self.principal, &self.voice_agent] {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part.as_bytes());
        }
        hash == hex::encode(digest.finalize())
    }

    pub(super) async fn read(
        &self,
        tenant: &Tenant<'_>,
        for_publication: bool,
    ) -> Result<Option<Evidence>> {
        if for_publication && !cfg!(feature = "durable-workflows") {
            return Err(Error::Invalid(
                "reviewed transcript publication requires durable workflows",
            ));
        }
        #[cfg(feature = "native-storage")]
        let _reservation = if for_publication {
            tenant.reserve_native_request(3 * MAX_DOCUMENT_BYTES)?
        } else {
            None
        };
        let scope = tenant.scope.clone();
        let evidence = self.clone();
        tenant
            .lease()
            .await?
            .reader()
            .call(move |reader| {
                let session = reader.get(&scope, SESSIONS, &evidence.session_id)?;
                let Some(session) = session.value.as_ref() else {
                    return Ok(None);
                };
                let session_body = &session.document.body;
                if session_body["session_id"] != evidence.session_id
                    || session_body["tenant"] != scope.tenant
                    || session_body["principal"] != evidence.principal
                    || !matches!(session_body["status"].as_str(), Some("ended" | "failed"))
                    || session_body["spec"]["recording_consent"] != true
                {
                    return Ok(None);
                }

                let transcript = reader.get(&scope, TRANSCRIPTS, &evidence.transcript_id)?;
                let Some(transcript) = transcript.value.as_ref() else {
                    return Ok(None);
                };
                let transcript_body = &transcript.document.body;
                let now = now_ms()?;
                let Some(transcript_at_ms) = transcript_body["ts_ms"].as_i64() else {
                    return Ok(None);
                };
                if transcript.version != evidence.transcript_version
                    || transcript_body["session_id"] != evidence.session_id
                    || transcript_body["role"] != "user"
                    || transcript_body["final_chunk"] != true
                    || !(0..=now).contains(&transcript_at_ms)
                {
                    return Ok(None);
                }

                let artifact = reader.get(&scope, ARTIFACTS, &evidence.artifact_id)?;
                let Some(artifact) = artifact.value.as_ref() else {
                    return Ok(None);
                };
                let body = &artifact.document.body;
                if artifact.version != evidence.artifact_version
                    || body["session_id"] != evidence.session_id
                    || body["kind"] != "candidates"
                    || body["review_status"] != "unverified"
                    || body["extraction_policy"] != "grounded_selection_v1"
                {
                    return Ok(None);
                }
                let Some(proposals) = body["proposals"].as_array() else {
                    return Ok(None);
                };
                if proposals.len() > MAX_PROPOSALS {
                    return Ok(None);
                }
                let mut matched = proposals.iter().filter(|proposal| {
                    proposal["proposal_id"] == evidence.proposal_id
                        && proposal["review_status"] == "unverified"
                        && proposal["evidence"]["collection"] == TRANSCRIPTS
                        && proposal["evidence"]["id"] == evidence.transcript_id
                        && proposal["evidence"]["version"] == evidence.transcript_version
                        && transcript_body["text"]
                            .as_str()
                            .is_some_and(|source| proposal["quote"].as_str() == Some(source.trim()))
                });
                let Some(proposal) = matched.next() else {
                    return Ok(None);
                };
                if matched.next().is_some() {
                    return Ok(None);
                }
                let job = if for_publication {
                    let Some(job_id) = body["job_id"].as_str().filter(|id| {
                        id.len() == 64 && id.bytes().all(|byte| byte.is_ascii_hexdigit())
                    }) else {
                        return Ok(None);
                    };
                    let collection = format!("{JOB_NAMESPACE}jobs/{SESSIONS}");
                    let row = reader.get(&scope, &collection, job_id)?;
                    let Some(row) = row.value.as_ref() else {
                        return Ok(None);
                    };
                    let job = &row.document.body["job"];
                    let result = &job["result"];
                    if job["id"] != job_id
                        || job["tenant_id"] != scope.tenant
                        || job["partition_id"] != scope.partition
                        || job["collection"] != SESSIONS
                        || job["workflow_id"].as_str().is_none_or(str::is_empty)
                        || job["state"] != "completed"
                        || job["task"]["kind"] != "external"
                        || job["task"]["handler"] != "candidates"
                        || job["task"]["payload"]["session_id"] != evidence.session_id
                        || result["artifact_id"] != evidence.artifact_id
                        || result["artifact_version"] != evidence.artifact_version
                    {
                        return Ok(None);
                    }
                    let mut canonical = body.clone();
                    canonical.sort_all_objects();
                    if result["artifact_digest"] != hex::encode(projection_digest(canonical)?) {
                        return Ok(None);
                    }
                    Some((collection, job_id.to_owned(), row.version))
                } else {
                    None
                };
                Ok(Some(Evidence {
                    evidence,
                    session_version: session.version,
                    transcript_at_ms,
                    proposal_projection: projection_digest((
                        &proposal["category"],
                        &proposal["attribute"],
                        &proposal["quote"],
                        &proposal["polarity"],
                        &proposal["classification"],
                    ))?,
                    job,
                }))
            })
            .await
    }
}

impl Evidence {
    pub(super) fn publish(self, input: &MemoryInput) -> Result<DocumentReadFence> {
        let Some(retained_until_ms) = input.retention_until_ms else {
            return Err(Error::Invalid(
                "reviewed transcript memory requires source retention",
            ));
        };
        if self.proposal_projection
            != projection_digest((
                &input.category,
                &input.key,
                &input.text,
                input.polarity,
                input.classification,
            ))?
            || input.classification == MemoryClassification::Inferred
        {
            return Err(Error::Invalid(
                "memory does not match the reviewed transcript proposal",
            ));
        }
        if self.transcript_at_ms >= retained_until_ms {
            return Err(Error::Invalid(
                "reviewed transcript source retention precedes the transcript",
            ));
        }
        Ok(DocumentReadFence::new(
            [
                (
                    SESSIONS.into(),
                    self.evidence.session_id,
                    self.session_version,
                ),
                (
                    TRANSCRIPTS.into(),
                    self.evidence.transcript_id,
                    self.evidence.transcript_version,
                ),
                (
                    ARTIFACTS.into(),
                    self.evidence.artifact_id,
                    self.evidence.artifact_version,
                ),
                self.job.ok_or(Error::NotFound)?,
            ],
            retained_until_ms,
        ))
    }
}
