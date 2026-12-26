use nexus_serving::{BootstrapReading, NexusBootstrap};
use orchestrate_nexus::server::Running;

/// The daemon reads its one bootstrap frame from standard input, and serves.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    NexusBootstrap::read_bootstrap(&mut std::io::stdin().lock())?.run()
}
