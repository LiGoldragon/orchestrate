//! Orchestrate's own wire: its call contracts and its name. The exchange
//! layer, the lanes and the admission they share are every Nexus's, in
//! `nexus-exchange`, and the bootstrap a Nexus starts with is every Nexus's,
//! in `nexus-serving`.
//!
//! The query of every exchange is a Call with its Caller: `public_call::Input`
//! on the public socket and `meta_call::Input` on the meta socket, each
//! greeting with the digest of its own authored source. The kinds declared in
//! `ethos/` are generated into `src/generated/` by ethos-zero.

pub mod exchange;
#[cfg(feature = "datom")]
pub mod reply;
#[rustfmt::skip]
#[path = "generated/meta_call.rs"]
pub mod meta_call;
#[rustfmt::skip]
#[path = "generated/public_call.rs"]
pub mod public_call;

pub use nexus_exchange::ValidAdmission;

use nexus_exchange::{ComponentName, ComponentTitle, MemoryFile, Named, SocketNames, SocketNaming};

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

/// What Orchestrate's name gives: its four socket names and its Matrix file.
pub trait Naming {
    /// The extension of the Matrix file, after the Nexus's name.
    const MEMORY_EXTENSION: &'static str = "matrix";

    /// `orchestrate.sock` and `orchestrate-meta.sock` are the Nexus's own;
    /// `orchestrate-translator.sock` and `orchestrate-meta-translator.sock`
    /// its translator's.
    fn socket_names() -> SocketNames;

    /// Orchestrate's Matrix file in its place's state directory:
    /// `orchestrate.matrix`.
    fn memory_file() -> MemoryFile;
}

impl Naming for OrchestrateNexus {
    fn socket_names() -> SocketNames {
        Self::name().socket_names()
    }

    fn memory_file() -> MemoryFile {
        MemoryFile(format!("{}.{}", Self::name().0, Self::MEMORY_EXTENSION))
    }
}
