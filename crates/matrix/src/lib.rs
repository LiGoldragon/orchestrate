//! What Orchestrate remembers, in one Matrix file reached only through the
//! Matrix engine: `Locks`, the locks it holds and the last LockId it gave.

use std::path::Path;

use matrix_engine::{
    Assertion, Engine, EngineOpen, EngineRecord, FamilyName, Mutation, QueryPlan, RecordKey,
    SchemaHash, SchemaVersion, TableDescriptor, TableName, TableReference,
};
use orchestrate::LockId;

#[path = "matrix.rs"]
mod generated;

pub use generated::Locks;
pub use matrix_engine::Error;

/// The Matrix's one table, and the one key its record stands under. These
/// name the storage, not anything a person sets.
const SCHEMA_VERSION: SchemaVersion = SchemaVersion::new(1);
const LOCKS_TABLE: TableName = TableName::new("orchestrate_locks_1");
const LOCKS_FAMILY: &str = "orchestrate-locks";
const LOCKS_SCHEMA: &str = "orchestrate-locks-1";
const LOCKS_KEY: &str = "locks";

impl EngineRecord for Locks {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(LOCKS_KEY)
    }
}

/// Orchestrate's Matrix, open.
pub struct Matrix {
    engine: Engine,
    locks: TableReference<Locks>,
}

/// What a Matrix does: it is opened at its path, it gives back the locks it
/// keeps, and it remembers the locks it is given, whole.
pub trait Remembering: Sized {
    fn open(path: &Path) -> Result<Self, Error>;
    fn recall(&self) -> Result<Locks, Error>;
    fn remember(&self, locks: Locks) -> Result<(), Error>;
}

impl Remembering for Matrix {
    /// The locks are written, none held and none given, the first time their
    /// Matrix is opened; locks already kept are left as they are.
    fn open(path: &Path) -> Result<Self, Error> {
        let descriptor = TableDescriptor::new(
            LOCKS_TABLE,
            FamilyName::new(LOCKS_FAMILY),
            SchemaHash::for_label(LOCKS_SCHEMA),
        );
        let mut engine =
            Engine::open(EngineOpen::new(path, SCHEMA_VERSION).with_family(&descriptor))?;
        let locks = engine.register_table(descriptor)?;
        let matrix = Matrix { engine, locks };
        if matrix.kept()?.is_none() {
            let none = Locks {
                lock_vector: Vec::new(),
                lock_id: LockId(0),
            };
            matrix.engine.assert(Assertion::new(matrix.locks, none))?;
        }
        Ok(matrix)
    }

    fn recall(&self) -> Result<Locks, Error> {
        self.kept()?.ok_or_else(|| Error::RecordNotFound {
            table: LOCKS_TABLE.as_str().into(),
            key: LOCKS_KEY.into(),
        })
    }

    fn remember(&self, locks: Locks) -> Result<(), Error> {
        self.engine.mutate(Mutation::new(self.locks, locks))?;
        Ok(())
    }
}

impl Matrix {
    fn kept(&self) -> Result<Option<Locks>, Error> {
        let snapshot = self
            .engine
            .match_records(QueryPlan::key(self.locks, RecordKey::new(LOCKS_KEY)))?;
        Ok(snapshot.records().first().cloned())
    }
}
