//! Both Orchestrate sockets speak `signal`'s exchange layer, which
//! `nexus-exchange` frames and `nexus-serving` serves. Each greets with the
//! digest of its own call contract's authored source.

use signal::{ContractDigest, Greeting, Handshake};

/// The authored source of the public call contract, whose digest greets the
/// public socket.
pub const PUBLIC_CALL_ETHOS: &str = include_str!("../ethos/public-call.ethos");

/// The authored source of the meta call contract, whose digest greets the
/// meta socket.
pub const META_CALL_ETHOS: &str = include_str!("../ethos/meta-call.ethos");

impl Greeting for crate::public_call::Input {
    const GREETING: ContractDigest = Handshake::of_source(PUBLIC_CALL_ETHOS).contract_digest;
}

impl Greeting for crate::meta_call::Input {
    const GREETING: ContractDigest = Handshake::of_source(META_CALL_ETHOS).contract_digest;
}
