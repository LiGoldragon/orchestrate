//! Orchestrate's translator as the serving every translator shares
//! (`translator-serving`) runs it: the bodies it writes for its public, meta
//! and emission lanes.

use orchestrate_wire::{meta_call, public_call, OrchestrateNexus};
use shared_translator::Caller;
use translator_serving::{
    EmissionAnswering, MetaTranslating, NexusFailure, PublicTranslating, Translator,
};

/// Orchestrate's translator, which holds nothing.
pub struct OrchestrateTranslator;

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
