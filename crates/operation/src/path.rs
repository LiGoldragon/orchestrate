//! The two rules a requested path is held to, as vision:orchestrate:0 rules
//! them (psyche-pattern 90f9ee7): a path is faulty when it is not absolute or
//! takes any step back, and two paths overlap when one is the other or lies
//! under it, in either direction, whoever holds it. Siblings do not overlap.
//! Paths are compared by their components, as the standard library reads them.

use std::path::{Component, Path};

use orchestrate::LockPath;

/// What a lock path is to the rules.
pub trait Placed {
    fn is_faulty(&self) -> bool;
    fn overlaps(&self, other: &Self) -> bool;
}

impl Placed for LockPath {
    fn is_faulty(&self) -> bool {
        let path = Path::new(&self.0);
        !path.is_absolute()
            || path
                .components()
                .any(|component| component == Component::ParentDir)
    }

    fn overlaps(&self, other: &Self) -> bool {
        let (this, that) = (Path::new(&self.0), Path::new(&other.0));
        this.starts_with(that) || that.starts_with(this)
    }
}
