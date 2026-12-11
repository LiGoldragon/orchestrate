use nexus_exchange::Named;
use orchestrate_translator::{Deploying, Deployment, OrchestrateTranslator};
use orchestrate_wire::OrchestrateNexus;
use translator_serving::{BootstrapReading, TranslatorBootstrap, TranslatorServing};

/// The translator takes its bootstrap from the pair launcher on standard
/// input, read first so the launcher's write is always taken, and its
/// deployment, the first text budget its place is seeded with, as its one
/// argument. It seeds the Nexus first and serves only once the seed is
/// answered Seeded or Kept; a deployment that is missing, unreadable or
/// refused ends it before any socket of its own exists, and its pair with it.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bootstrap = TranslatorBootstrap::read_standard_input()?;
    let mut arguments = std::env::args().skip(1);
    let (Some(deployment), None) = (arguments.next(), arguments.next()) else {
        return Err(format!(
            "usage: {}-translator '<deployment>'",
            OrchestrateNexus::name().0
        )
        .into());
    };
    let first_text_budget = deployment.first_text_budget()?;
    let translator = OrchestrateTranslator::try_from(&bootstrap)?;
    translator.seed(first_text_budget)?;
    match TranslatorServing::serve(translator, bootstrap)? {}
}
