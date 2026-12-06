//! Orchestrate's daemon: it starts from the one bootstrap frame its pair
//! launcher writes, opens its Matrix, and serves its public and meta sockets
//! through the serving every Nexus shares (`nexus-serving`).

pub mod bootstrap;
pub mod server;
