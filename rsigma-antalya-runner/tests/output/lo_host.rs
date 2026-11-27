//! Test custody only: hash witness using LO's Store, no cryptographic custody claim.
//! The provider cannot dispatch. This fixture qualifies retained intake only.
use lo_tasks::domain_task::{
    Anchor, DomainProfile, RuntimeHost,
    capabilities::*,
    domain::{Decision, Result, Target, error, hash},
    model::*,
    retained::Store,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, path::Path};

#[derive(Clone, Serialize, Deserialize)]
pub struct Head {
    pin: [u8; 32],
    committed: [u8; 32],
    prepared: Option<[u8; 32]>,
}
pub struct Witness(Store<Head>);
impl Anchor for Witness {
    type Preparation = [u8; 32];
    fn prepare_creation(initial: &impl Serialize) -> Result<Self::Preparation> {
        hash(initial)
    }
    fn prepared_public_key(p: &Self::Preparation) -> Result<Vec<u8>> {
        Ok(p.to_vec())
    }
    fn create_prepared(
        path: &Path,
        initial: &impl Serialize,
        pin: &Self::Preparation,
    ) -> Result<Self> {
        if hash(initial)? != *pin {
            return Err(error("fixture genesis mismatch"));
        }
        Ok(Self(Store::create(
            path,
            Head {
                pin: *pin,
                committed: *pin,
                prepared: None,
            },
        )?))
    }
    fn open(path: &Path) -> Result<Self> {
        Ok(Self(Store::open(path)?))
    }
    fn public_key(&self) -> Vec<u8> {
        self.0.value.pin.to_vec()
    }
    fn verify(&self, state: &impl Serialize) -> Result<()> {
        if hash(state)? != self.0.value.committed {
            return Err(error("fixture head mismatch"));
        }
        Ok(())
    }
    fn prepare(&mut self, previous: &impl Serialize, next: &impl Serialize) -> Result<()> {
        self.verify(previous)?;
        if self.0.value.prepared.is_some() {
            return Err(error("fixture pending write"));
        }
        let mut head = self.0.value.clone();
        head.prepared = Some(hash(next)?);
        self.0.save(head)
    }
    fn finish(&mut self, next: &impl Serialize) -> Result<()> {
        let digest = hash(next)?;
        if self.0.value.prepared != Some(digest) {
            return Err(error("fixture successor mismatch"));
        }
        let mut head = self.0.value.clone();
        head.committed = digest;
        head.prepared = None;
        self.0.save(head)
    }
    fn recover(&mut self, state: &impl Serialize) -> Result<()> {
        if self.0.value.prepared == Some(hash(state)?) {
            return self.finish(state);
        }
        self.verify(state)?;
        let mut head = self.0.value.clone();
        head.prepared = None;
        self.0.save(head)
    }
    fn sign_export(&self, _: &Value) -> Result<Value> {
        Err(error("fixture cannot sign exports"))
    }
}
pub struct Host;
impl RuntimeHost for Host {
    type Anchor = Witness;
    fn eligible(_: &str, _: &str, start: u64, end: u64, now: u64) -> Result<bool> {
        Ok(start <= now && now < end)
    }
    fn migration_nonce() -> Result<[u8; 16]> {
        Ok(*uuid::Uuid::new_v4().as_bytes())
    }
}
pub type Engine<P = Provider> = lo_tasks::domain_task::Engine<Profile, P, Host>;
pub struct Profile;
impl DomainProfile for Profile {
    fn id(&self) -> &str {
        "detection-test"
    }
    fn revision(&self) -> &str {
        "detection-test/1"
    }
    fn operations(&self) -> Vec<&str> {
        vec![
            "antalya.query",
            "antalya.source.copy",
            "antalya.source.release",
            "antalya.snapshot.acquire",
            "antalya.snapshot.release",
        ]
    }
    fn valid_arguments(&self, op: &str, args: &Value) -> bool {
        if op == "antalya.query" {
            rsigma_antalya_runner::lo::RunIntent::restore(args).is_ok()
                || rsigma_antalya_runner::lo::BatchRunIntent::restore(args).is_ok()
        } else if matches!(op, "antalya.snapshot.acquire" | "antalya.snapshot.release") {
            rsigma_antalya_runner::lo::SnapshotIntent::restore(args)
                .is_ok_and(|intent| intent.operation_name() == op)
        } else {
            rsigma_antalya_runner::lo::SourceIntent::restore(args)
                .is_ok_and(|intent| intent.operation().name() == op)
        }
    }
    fn assess(&self, op: &str, args: &Value, facts: &BTreeMap<String, bool>) -> Decision {
        if !self.valid_arguments(op, args) {
            Decision::Reject
        } else if facts.get("approved") == Some(&true) {
            Decision::Accept
        } else {
            Decision::Unknown
        }
    }
}
pub fn target() -> Target {
    Target {
        provider: "antalya".into(),
        tenant: "tenant-a".into(),
        subject: "windows".into(),
    }
}
pub struct Provider;
impl lo_tasks::domain_task::Provider for Provider {
    fn binding(&self) -> Result<Binding> {
        Ok(Binding {
            id: "intake-only".into(),
            revision: "intake-only/1".into(),
            target: target(),
            identity: "a".repeat(64),
            capabilities: Capabilities {
                isolation: EffectIsolation::Serialized,
                receipt_lookup: Retention::Unsupported,
                idempotency: None,
                conditional_mutation: ConditionalMutation::Unsupported,
                asynchronous: false,
                cancellation: Cancellation::Unsupported,
                fencing: Fencing::Unsupported,
                non_application: NonApplication::Unsupported,
            },
        })
    }
    fn version(&self) -> Option<u64> {
        None
    }
    fn advance_fence(&mut self, _: u64) -> Result<()> {
        Ok(())
    }
    fn dispatch(
        &mut self,
        _: &Invocation,
        _: u64,
        _: u64,
        _: u64,
        _: Option<u64>,
    ) -> Result<Observation> {
        Err(error("fixture must not dispatch"))
    }
    fn observe(&mut self, _: &Invocation, _: u64) -> Result<Observation> {
        Err(error("fixture must not observe"))
    }
    fn cancel(&mut self, _: &Invocation, _: u64, _: u64) -> Result<Observation> {
        Err(error("fixture must not cancel"))
    }
}
pub fn spec() -> TaskSpec {
    // Match maintained LO fields explicitly so interface drift fails compilation.
    TaskSpec {
        computation: None,
        capacity: None,
        id: "detection-1".into(),
        profile: "detection-test".into(),
        profile_revision: "detection-test/1".into(),
        domain_contract: None,
        derivation: None,
        target: target(),
        owner: "owner".into(),
        collector: "collector".into(),
        fact_sources: vec![FactSource {
            id: "host".into(),
            fields: vec!["approved".into()],
        }],
        max_evidence_revisions: 2,
        require_conditional_mutation: false,
        require_upstream_fence: false,
        workers: vec!["worker".into()],
        operations: vec!["antalya.query".into()],
        goal_alternatives: vec![vec!["antalya.query".into()]],
        recipients: vec![],
        disclosure_fields: vec![],
        max_effects: 1,
        max_disclosures: 0,
        max_polls: 1,
        max_retries: 0,
        max_cancellations: 0,
        lease_ttl: 30,
        created_at: 1000,
        expires_at: 2000,
        recovery_until: 3000,
    }
}
pub fn evidence() -> Evidence {
    Evidence {
        issuer: "collector".into(),
        target: target(),
        revision: 1,
        supersedes_revision: None,
        observed_at: 1000,
        valid_until: 2000,
        observations: vec![FactObservation {
            source: "host".into(),
            field: "approved".into(),
            value: true,
            kind: EvidenceKind::Observation,
            coverage: Coverage::Complete,
            observed_at: 1000,
            valid_until: 2000,
        }],
    }
}
