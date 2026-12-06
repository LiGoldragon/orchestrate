use nexus_serving::{BootstrapReading, NexusBootstrap};
use orchestrate_nexus::bootstrap::Validating;
use orchestrate_nexus::server::Running;

/// The daemon reads its one bootstrap frame from standard input, closes it,
/// checks the bootstrap against the login it runs as, and serves.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bootstrap = {
        let mut input = std::io::stdin().lock();
        let bootstrap = NexusBootstrap::read_bootstrap(&mut input)?;
        drop(input);
        bootstrap
    };
    nix::unistd::close(0)?;
    bootstrap.validated(i64::from(nix::unistd::geteuid().as_raw()))?;
    bootstrap.run()
}
