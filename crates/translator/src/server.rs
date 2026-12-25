//! Orchestrate's translator as the serving every translator shares
//! (`translator-serving`) runs it: the bodies it writes for its public, meta
//! and emission lanes, and the first value its deployment seeds.
//!
//! The Nexus alone keeps the text budget, in its Matrix; the translator keeps
//! no copy. Before it serves, the translator seeds the deployment's first
//! budget through the Nexus's meta socket, and serves only once the Nexus has
//! answered Seeded or Kept: until then no translator socket exists, so no
//! ordinary request is admitted. The translator keeps no settings
//! (translator-serving 0.6.0), so every request, ordinary and meta, is read
//! within the budget of the bootstrap that started it. The ordinary chart has
//! no Configure; the budget the Nexus keeps is set through orchestrate-meta
//! alone (ruling a8c9).

use std::sync::Arc;
use std::time::Instant;

use nexus_exchange::SocketPaths;
use nexus_querying::Patience;
use orchestrate_wire::{meta_call, public_call, OrchestrateNexus, ValidAdmission};
use shared_translator::placement::Place;
use shared_translator::{Caller, ProcessId, UserId};
use signal::FrameCapacity;
use translator_serving::{
    Budgeting, EmissionAnswering, MetaTranslating, NexusCalling, NexusFailure, PublicTranslating,
    Translator, TranslatorBootstrap, TranslatorError, ValidTextBudget,
};

/// The translator of one place: where its Nexus is, and the admission every
/// call it makes of the Nexus is bounded by.
#[derive(Clone)]
pub struct OrchestrateTranslator {
    shared: Arc<Shared>,
}

struct Shared {
    place: Place,
    admission: ValidAdmission,
}

/// The translator a bootstrap starts, not yet serving.
impl TryFrom<&TranslatorBootstrap> for OrchestrateTranslator {
    type Error = &'static str;

    fn try_from(bootstrap: &TranslatorBootstrap) -> Result<Self, Self::Error> {
        Ok(Self {
            shared: Arc::new(Shared {
                place: bootstrap.place.clone(),
                admission: ValidAdmission::try_from(&bootstrap.admission)?,
            }),
        })
    }
}

/// A deployment as its one datom: the first text budget its place is seeded
/// with.
pub trait Deployment {
    /// The text budget the datom names, read whole within Signal's own bounds.
    fn first_text_budget(&self) -> Result<meta::TextBudget, String>;
}

impl Deployment for str {
    fn first_text_budget(&self) -> Result<meta::TextBudget, String> {
        shared_translator::decode::<meta::TextBudget>(self, &mut ValidTextBudget::MAXIMUM.budget())
            .map_err(|error| format!("{error:?}"))
    }
}

/// The Nexus's answer to the deployment's seed that admits ordinary text: the
/// seed was taken, or a budget already kept was left as it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Readiness {
    Seeded(meta::TextBudget),
    Kept(meta::TextBudget),
}

/// What a translator does before it serves.
pub trait Deploying {
    /// Seeds the deployment's first text budget through the Nexus's meta
    /// socket, tried again while the socket is not yet answering, within the
    /// admission deadline. Any answer but Seeded or Kept is an error, and the
    /// translator does not serve.
    fn seed(&self, text_budget: meta::TextBudget) -> Result<Readiness, TranslatorError>;
}

/// What the translator does inside itself.
trait Inside {
    fn paths(&self) -> SocketPaths<OrchestrateNexus>;
    fn capacity(&self) -> FrameCapacity;
    /// The translator itself as the caller of the calls it makes of its own.
    fn own_caller() -> Caller;
    /// One call of the Nexus's meta socket, its one answer within one
    /// admission deadline.
    fn meta_exchange(&self, input: meta::Input) -> Result<meta::Output, TranslatorError>;
    /// The same call, tried again after the admission's retry delay until the
    /// Nexus's meta socket answers or the admission deadline passes.
    fn patient_exchange(&self, input: meta::Input) -> Result<meta::Output, TranslatorError>;
}

impl Inside for OrchestrateTranslator {
    fn paths(&self) -> SocketPaths<OrchestrateNexus> {
        SocketPaths::from(&self.shared.place)
    }

    fn capacity(&self) -> FrameCapacity {
        FrameCapacity::from(self.shared.admission.frame_capacity)
    }

    fn own_caller() -> Caller {
        Caller {
            user_id: UserId(i64::from(nix::unistd::getuid().as_raw())),
            process_id: ProcessId(i64::from(std::process::id())),
        }
    }

    fn meta_exchange(&self, input: meta::Input) -> Result<meta::Output, TranslatorError> {
        let deadline = Instant::now()
            .checked_add(self.shared.admission.deadline)
            .ok_or_else(|| TranslatorError::Signal("meta call deadline overflow".into()))?;
        let mut answer: Option<meta_call::Output> = None;
        NexusCalling::<meta_call::Output>::call(
            Self::meta_call(Self::own_caller(), input),
            &self.paths().meta,
            Patience::Until(deadline),
            self.capacity(),
            |response| {
                answer = Some(response);
                Ok(())
            },
        )?;
        let response = answer.ok_or_else(|| {
            TranslatorError::Signal("the Nexus ended the meta call unanswered".into())
        })?;
        Self::meta_answered(response).map_err(TranslatorError::from)
    }

    fn patient_exchange(&self, input: meta::Input) -> Result<meta::Output, TranslatorError> {
        let deadline = Instant::now()
            .checked_add(self.shared.admission.deadline)
            .ok_or_else(|| TranslatorError::Signal("deployment deadline overflow".into()))?;
        loop {
            match self.meta_exchange(input.clone()) {
                Ok(output) => return Ok(output),
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(self.shared.admission.retry_delay)
                }
                Err(error) => return Err(error),
            }
        }
    }
}

impl Deploying for OrchestrateTranslator {
    fn seed(&self, text_budget: meta::TextBudget) -> Result<Readiness, TranslatorError> {
        match self.patient_exchange(meta::Input::Seed(text_budget))? {
            meta::Output::Seeded(seeded) => Ok(Readiness::Seeded(seeded)),
            meta::Output::Kept(kept) => Ok(Readiness::Kept(kept)),
            other => Err(TranslatorError::Signal(format!(
                "the deployment's seed was not taken: {other:?}"
            ))),
        }
    }
}

impl Translator for OrchestrateTranslator {
    type Component = OrchestrateNexus;
}

impl PublicTranslating for OrchestrateTranslator {
    type PublicInput = orchestrate::Input;
    type PublicOutput = orchestrate::Output;
    type PublicCall = public_call::Input;
    type PublicResponse = public_call::Output;

    fn public_call(caller: Caller, input: orchestrate::Input) -> public_call::Input {
        public_call::Input::Call(public_call::Call_Data {
            caller,
            query: input,
        })
    }

    fn public_answered(response: public_call::Output) -> Result<orchestrate::Output, NexusFailure> {
        match response {
            public_call::Output::Answered(output) => Ok(output),
            public_call::Output::Failed(message) => Err(NexusFailure(message)),
        }
    }
}

impl MetaTranslating for OrchestrateTranslator {
    type MetaInput = meta::Input;
    type MetaOutput = meta::Output;
    type MetaCall = meta_call::Input;
    type MetaResponse = meta_call::Output;

    /// Every meta query is carried to the Nexus whole: it keeps the setting.
    fn meta_call(caller: Caller, input: meta::Input) -> meta_call::Input {
        meta_call::Input::Call(meta_call::Call_Data {
            caller,
            query: input,
        })
    }

    fn meta_answered(response: meta_call::Output) -> Result<meta::Output, NexusFailure> {
        match response {
            meta_call::Output::Answered(output) => Ok(output),
            meta_call::Output::Failed(message) => Err(NexusFailure(message)),
        }
    }
}

/// Orchestrate sends its translator no emission: the Nexus has no effect in
/// the world to ask of it. The serving still asks every translator for this lane,
/// so the lane is carried by the smallest type that satisfies its bounds: `()`
/// archives, restores and is signalized without any declaration. (An empty
/// enum would be the uninhabited type, but rkyv's derive generates a
/// `repr(u8)` tag enum that a zero-variant enum cannot have.) Were one ever
/// sent, it is answered with the same nothing.
impl EmissionAnswering for OrchestrateTranslator {
    type Emission = ();
    type Outcome = ();

    fn emitted(&self, _emission: ()) -> Result<(), nexus::Unobserved> {
        Ok(())
    }
}
