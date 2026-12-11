//! A matched CLI refuses retired Datoms before making any request. These
//! types describe text only: neither binary Signal carries a retired input.

use std::process::ExitCode;

use datom_codec::{Composing, Compositional, Datomizable};
use orchestrate_wire::OrchestrateNexus;
use protos::{Compactable, Protosizable};
use translator_client::{InvocationRefusal, RefusalReporting, TextCommand, TextLane};
use translator_serving::{Budgeting, ValidTextBudget};

#[derive(Compositional, Datomizable)]
enum ObserveSelection {
    Locks,
}

#[derive(Compositional, Datomizable)]
struct SocketConfiguration {
    ordinary_socket_path: String,
    meta_socket_path: String,
}

#[derive(Compositional, Datomizable)]
enum RetiredForm {
    Observe(ObserveSelection),
    Configure(SocketConfiguration),
    ReverseMetaConfiguration,
}

#[derive(Datomizable)]
struct Retirement {
    retired_form: RetiredForm,
    replacement_form: Option<orchestrate::Input>,
}

#[derive(Datomizable)]
enum Refusal {
    RetiredRequest(Retirement),
}

fn read<T: Composing>(text: &str) -> Option<T> {
    shared_translator::decode(text, &mut ValidTextBudget::MAXIMUM.budget()).ok()
}

impl Retirement {
    fn from_text(lane: &TextLane, text: &str) -> Option<Self> {
        let retired_form = read::<RetiredForm>(text)?;
        let replacement_form = match (lane, &retired_form) {
            (TextLane::PublicText, RetiredForm::Observe(_)) => Some(orchestrate::Input::Observe),
            (TextLane::PublicText, RetiredForm::Configure(_))
            | (TextLane::MetaText, RetiredForm::ReverseMetaConfiguration) => None,
            // A pair of integers also reads as old strings. A well-formed
            // modern meta request always belongs to the new contract.
            (TextLane::MetaText, RetiredForm::Configure(_))
                if read::<meta::Input>(text).is_none() =>
            {
                None
            }
            _ => return None,
        };
        Some(Self {
            retired_form,
            replacement_form,
        })
    }
}

/// Refuses a retired form locally; otherwise runs the matched text command.
pub fn run_invocation<Command: TextCommand>(
    lane: TextLane,
    arguments: impl Iterator<Item = String>,
) -> ExitCode {
    let mut arguments = arguments.peekable();
    let first = arguments.next();
    if let Some(text) = first.as_deref().filter(|_| arguments.peek().is_none()) {
        if let Some(retirement) = Retirement::from_text(&lane, text) {
            let refusal = Refusal::RetiredRequest(retirement);
            eprintln!("{}", refusal.datomize(Vec::new()).protosize().compact());
            return ExitCode::from(InvocationRefusal::EXIT);
        }
    }
    Command::run::<OrchestrateNexus>(lane, first.into_iter().chain(arguments))
}
