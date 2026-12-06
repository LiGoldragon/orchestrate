use orchestrate_translator::run_invocation;
use translator_client::{TextInvocation, TextLane};

fn main() -> std::process::ExitCode {
    run_invocation::<TextInvocation>(TextLane::MetaText, std::env::args().skip(1))
}
