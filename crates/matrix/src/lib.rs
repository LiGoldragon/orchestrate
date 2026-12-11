//! What Orchestrate remembers, in one Matrix file reached only through the
//! Matrix engine: its domain record, `Locks`, the locks it holds and the last
//! LockId it gave; and beside it the standard Nexus metadata, `Metadata`, the
//! shared configuration's state (nexus:0, First configuration).

use std::path::Path;

use matrix_engine::{
    Assertion, Engine, EngineOpen, EngineRecord, FamilyName, Mutation, QueryPlan, RecordKey,
    SchemaHash, SchemaVersion, TableDescriptor, TableName, TableReference,
};
use nexus::Configurable;
use orchestrate::LockId;

#[path = "matrix.rs"]
mod generated;

pub use generated::{Locks, Metadata, Settings};
pub use matrix_engine::Error;

/// The Matrix's tables, and the one key each record stands under.
/// These name the storage, not anything a person sets. The metadata's schema
/// is the second: format 1.1.0 holds the text budget alone, where 1.0.0 held
/// five settings. No store of 1.0.0 was kept, so none is upgraded; one met is
/// refused by its schema, never reinitialized.
const SCHEMA_VERSION: SchemaVersion = SchemaVersion::new(1);
const LOCKS_TABLE: TableName = TableName::new("orchestrate_locks_1");
const LOCKS_FAMILY: &str = "orchestrate-locks";
const LOCKS_SCHEMA: &str = "orchestrate-locks-1";
const LOCKS_KEY: &str = "locks";
const METADATA_TABLE: TableName = TableName::new("orchestrate_metadata_1");
const METADATA_FAMILY: &str = "orchestrate-metadata";
const METADATA_SCHEMA: &str = "orchestrate-metadata-2";
const METADATA_KEY: &str = "metadata";

/// A record the Matrix keeps one of: its table, its key, what it is before
/// anything was ever written, and how it is read and written there.
pub trait Kept: EngineRecord + Sized {
    fn descriptor() -> TableDescriptor<Self>;
    fn key() -> RecordKey;
    fn empty() -> Self;
    fn recorded(matrix: &Matrix) -> Result<Option<Self>, Error>;
    fn first_written(self, matrix: &Matrix) -> Result<(), Error>;
    fn rewritten(self, matrix: &Matrix) -> Result<(), Error>;
}

impl EngineRecord for Locks {
    fn record_key(&self) -> RecordKey {
        Self::key()
    }
}

impl Kept for Locks {
    fn descriptor() -> TableDescriptor<Self> {
        TableDescriptor::new(
            LOCKS_TABLE,
            FamilyName::new(LOCKS_FAMILY),
            SchemaHash::for_label(LOCKS_SCHEMA),
        )
    }

    fn recorded(matrix: &Matrix) -> Result<Option<Self>, Error> {
        let snapshot = matrix
            .engine
            .match_records(QueryPlan::key(matrix.locks, Self::key()))?;
        Ok(snapshot.records().first().cloned())
    }

    fn first_written(self, matrix: &Matrix) -> Result<(), Error> {
        matrix.engine.assert(Assertion::new(matrix.locks, self))?;
        Ok(())
    }

    fn rewritten(self, matrix: &Matrix) -> Result<(), Error> {
        matrix.engine.mutate(Mutation::new(matrix.locks, self))?;
        Ok(())
    }

    fn key() -> RecordKey {
        RecordKey::new(LOCKS_KEY)
    }

    /// None held, none given.
    fn empty() -> Self {
        Locks {
            lock_vector: Vec::new(),
            lock_id: LockId(0),
        }
    }
}

impl EngineRecord for Metadata {
    fn record_key(&self) -> RecordKey {
        Self::key()
    }
}

impl Kept for Metadata {
    fn descriptor() -> TableDescriptor<Self> {
        TableDescriptor::new(
            METADATA_TABLE,
            FamilyName::new(METADATA_FAMILY),
            SchemaHash::for_label(METADATA_SCHEMA),
        )
    }

    fn recorded(matrix: &Matrix) -> Result<Option<Self>, Error> {
        let snapshot = matrix
            .engine
            .match_records(QueryPlan::key(matrix.metadata, Self::key()))?;
        Ok(snapshot.records().first().cloned())
    }

    fn first_written(self, matrix: &Matrix) -> Result<(), Error> {
        matrix
            .engine
            .assert(Assertion::new(matrix.metadata, self))?;
        Ok(())
    }

    fn rewritten(self, matrix: &Matrix) -> Result<(), Error> {
        matrix.engine.mutate(Mutation::new(matrix.metadata, self))?;
        Ok(())
    }

    fn key() -> RecordKey {
        RecordKey::new(METADATA_KEY)
    }

    /// No text budget set, none seeded, and meta Configure never done.
    fn empty() -> Self {
        Metadata(nexus::ConfigurationState::from_default(Settings(None)))
    }
}

/// Orchestrate's Matrix, open.
pub struct Matrix {
    engine: Engine,
    locks: TableReference<Locks>,
    metadata: TableReference<Metadata>,
}

/// What a Matrix does: it is opened at its path, it gives back a record it
/// keeps, and it remembers a record it is given, whole.
pub trait Remembering: Sized {
    fn open(path: &Path) -> Result<Self, Error>;
    fn recall<Record: Kept>(&self) -> Result<Record, Error>;
    fn remember<Record: Kept>(&self, record: Record) -> Result<(), Error>;
}

impl Remembering for Matrix {
    fn open(path: &Path) -> Result<Self, Error> {
        let mut engine = Engine::open(
            EngineOpen::new(path, SCHEMA_VERSION)
                .with_family(&Locks::descriptor())
                .with_family(&Metadata::descriptor()),
        )?;
        let locks = engine.register_table(Locks::descriptor())?;
        let metadata = engine.register_table(Metadata::descriptor())?;
        let matrix = Matrix {
            engine,
            locks,
            metadata,
        };
        matrix.established::<Locks>()?;
        matrix.established::<Metadata>()?;
        Ok(matrix)
    }

    fn recall<Record: Kept>(&self) -> Result<Record, Error> {
        Ok(Record::recorded(self)?.unwrap_or_else(Record::empty))
    }

    fn remember<Record: Kept>(&self, record: Record) -> Result<(), Error> {
        record.rewritten(self)
    }
}

impl Matrix {
    /// A record is written empty the first time its Matrix is opened, and a
    /// record already kept is left as it is.
    fn established<Record: Kept>(&self) -> Result<(), Error> {
        if Record::recorded(self)?.is_none() {
            Record::empty().first_written(self)?;
        }
        Ok(())
    }
}
