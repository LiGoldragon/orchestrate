//! The shared Nexus configuration, answered on the meta surface alone:
//! Orchestrate's one setting, the text budget its translator reads ordinary
//! text within, kept in the Matrix's metadata. The ordinary chart has no
//! Configure (vision:orchestrate:0, ruling a8c9).
//!
//! - Configure replaces the budget and records the meta Configure as done.
//! - Seed is the deployment's first value: it sets the budget only while none
//!   is kept, in the one turn its signal has, so no Configure can land between
//!   a read and a write; a kept budget is answered Kept and left as it is. A
//!   Seed is no Configure, so it leaves the meta Configure record as it was.
//! - Read answers the budget kept, or Unset.

use meta::{Answering, Output, TextBudget};
use nexus::Configurable;
use orchestrate_matrix::{Metadata, Settings};

use crate::Turn;

/// A setting whose value its consumer can run with, or cannot.
pub trait Runnable {
    fn is_runnable(&self) -> bool;
}

impl Runnable for TextBudget {
    /// A text budget is accepted exactly when the translator that reads within
    /// it accepts it: at least one node and one level, within Signal's own
    /// bounds (translator-serving 2739d58, `ValidTextBudget`).
    fn is_runnable(&self) -> bool {
        usize::try_from(self.node_limit.0)
            .is_ok_and(|nodes| (1..=signal::MAXIMUM_SIGNAL_BYTES).contains(&nodes))
            && usize::try_from(self.depth_limit.0)
                .is_ok_and(|depth| (1..=signal::MAXIMUM_SIGNAL_DEPTH).contains(&depth))
    }
}

impl Answering for Turn<Metadata> {
    fn configure(&self, text_budget: &TextBudget) -> Result<TextBudget, Output> {
        if !text_budget.is_runnable() {
            return Err(Output::ConfigureRefused(text_budget.clone()));
        }
        self.record
            .borrow_mut()
            .0
            .meta_configure(Settings(Some(text_budget.clone())));
        Ok(text_budget.clone())
    }

    /// An unrunnable seed is refused whether or not a budget is kept: the
    /// deployment that sent it is at fault, and is told so.
    fn seed(&self, text_budget: &TextBudget) -> Result<TextBudget, Output> {
        if !text_budget.is_runnable() {
            return Err(Output::SeedRefused(text_budget.clone()));
        }
        let mut metadata = self.record.borrow_mut();
        if let Some(established) = &metadata.0.desired_configuration.0 {
            return Err(Output::Kept(established.clone()));
        }
        metadata.0.desired_configuration.0 = Some(text_budget.clone());
        Ok(text_budget.clone())
    }

    fn read(&self) -> Result<TextBudget, Output> {
        self.record
            .borrow()
            .0
            .desired_configuration()
            .0
            .clone()
            .ok_or(Output::Unset)
    }
}
