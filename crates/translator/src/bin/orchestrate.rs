use orchestrate_wire::OrchestrateNexus;
use translator_client::{TextCommand, TextInvocation, TextLane};

fn main() -> std::process::ExitCode {
    TextInvocation::run::<OrchestrateNexus>(TextLane::PublicText, std::env::args().skip(1))
}
