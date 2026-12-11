use std::process::ExitCode;

use nexus_exchange::Named;
use orchestrate_translator::run_invocation;
use orchestrate_wire::reply::ReplyCompacting;
use translator_client::{
    AnswerPrinting, ClientError, ConfigurationFile, ConfigurationLocating, InvocationRefusal,
    Invoking, Printed, RefusalReporting, TextCommand, TextInvocation, TextLane, TextRequesting,
};

struct CompactInvocation(TextInvocation);

impl AnswerPrinting for CompactInvocation {
    fn print_answers(&self) -> Result<Printed, ClientError> {
        let mut printed = Ok(Printed {});
        self.0.client.request_stream(&self.0.text, |answer| {
            printed = answer
                .compact_reply()
                .map(|reply| {
                    println!("{reply}");
                    Printed {}
                })
                .map_err(|error| ClientError::Protocol(error.to_string()));
            printed.is_ok()
        })?;
        printed
    }
}

impl TextCommand for CompactInvocation {
    fn run<Component: Named>(lane: TextLane, arguments: impl Iterator<Item = String>) -> ExitCode {
        let invocation = ConfigurationFile::of_process::<Component>()
            .map_err(InvocationRefusal::Configuration)
            .and_then(|configuration| {
                TextInvocation::from_arguments::<Component>(lane, arguments, &configuration)
            });
        match invocation {
            Ok(invocation) => match Self(invocation).print_answers() {
                Ok(Printed {}) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("{error}");
                    ExitCode::FAILURE
                }
            },
            Err(refusal) => {
                eprintln!("{}", refusal.text::<Component>());
                ExitCode::from(InvocationRefusal::EXIT)
            }
        }
    }
}

fn main() -> ExitCode {
    run_invocation::<CompactInvocation>(TextLane::PublicText, std::env::args().skip(1))
}
