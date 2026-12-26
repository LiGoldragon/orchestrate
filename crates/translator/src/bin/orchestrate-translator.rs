use orchestrate_translator::OrchestrateTranslator;
use translator_serving::TranslatorRunning;

/// The translator takes its bootstrap from the pair launcher on standard
/// input, and serves.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    match TranslatorRunning::run(OrchestrateTranslator)? {}
}
