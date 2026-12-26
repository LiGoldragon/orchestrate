//! Orchestrate's translator: the bodies it writes for the serving every
//! translator shares (`translator-serving`). It keeps nothing; the limits it
//! reads text within are its launcher's.

mod server;

pub use server::OrchestrateTranslator;
