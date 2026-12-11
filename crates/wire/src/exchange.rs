//! Authored sources of Orchestrate’s two call contracts. Ethos Zero emits
//! each call’s `DIGEST` and `signal::Contracted` implementation beside its
//! `Input` in the corresponding generated module.

/// The public call declaration.
pub const PUBLIC_CALL_ETHOS: &str = include_str!("../ethos/public-call.ethos");

/// The meta call declaration.
pub const META_CALL_ETHOS: &str = include_str!("../ethos/meta-call.ethos");
