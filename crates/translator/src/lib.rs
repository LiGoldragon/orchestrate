//! Orchestrate's translator: the bodies it writes for the serving every
//! translator shares (`translator-serving`), the first value its deployment
//! seeds, and its CLIs on the client end (`translator-client`). It keeps no
//! setting of its own: the Nexus holds the text budget.

mod invocation;
pub mod server;

pub use invocation::run_invocation;
pub use server::{
    Deploying, Deployment, LookingUp, OrchestrateReady, OrchestrateTranslator, Readiness,
};
