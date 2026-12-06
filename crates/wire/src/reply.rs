use protos::{BoundedProtosizable, Compactable, ReaderBudget};

/// The compact layout of a single text reply, without changing its data.
pub trait ReplyCompacting {
    fn compact_reply(&self) -> Result<String, Box<dyn std::error::Error>>;
}

impl ReplyCompacting for str {
    fn compact_reply(&self) -> Result<String, Box<dyn std::error::Error>> {
        // A structural node accounts for at least one byte of the framed reply.
        let mut budget = ReaderBudget::try_from(self.len())?;
        Ok(self.protosize_with(&mut budget)?.compact())
    }
}
