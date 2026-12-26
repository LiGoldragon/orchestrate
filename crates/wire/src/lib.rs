//! Orchestrate's own wire: its call contracts and its name. The exchange
//! layer, the lanes and the admission they share are every Nexus's, in
//! `nexus-exchange`, and the bootstrap a Nexus starts with is every Nexus's,
//! in `nexus-serving`.
//!
//! The query of every exchange is a Call: `public_call::Input` on the public
//! socket and `meta_call::Input` on the meta socket, each greeting with its
//! generated composed digest. The kinds declared in `ethos/` are generated
//! into `src/generated/` by ethos-zero.

#[rustfmt::skip]
#[path = "generated/meta_call.rs"]
pub mod meta_call;
#[rustfmt::skip]
#[path = "generated/public_call.rs"]
pub mod public_call;

pub use nexus_exchange::ValidAdmission;

use nexus_exchange::{ComponentName, ComponentTitle, MemoryFile, Named};

/// Orchestrate, which its sockets and its memory file are named after.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OrchestrateNexus;

impl Named for OrchestrateNexus {
    fn name() -> ComponentName {
        ComponentName("orchestrate".into())
    }

    fn title() -> ComponentTitle {
        ComponentTitle("Orchestrate".into())
    }
}

/// What Orchestrate's name gives: its Matrix file.
pub trait Naming {
    /// Orchestrate's Matrix file in its place's state directory:
    /// `orchestrate.matrix`.
    fn memory_file() -> MemoryFile;
}

impl Naming for OrchestrateNexus {
    fn memory_file() -> MemoryFile {
        MemoryFile(format!("{}.matrix", Self::name().0))
    }
}
