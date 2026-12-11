//! What Orchestrate does: it takes one signal at a time, changes its Matrix
//! alone, and answers each signal with the output the Signal pairs with it.

use std::cell::RefCell;
use std::path::Path;
use std::sync::Mutex;

use orchestrate::{
    Answerable, Answering, FlowId, Give_Data, Input, Lock, LockId, LockRequest, Output,
};
use orchestrate_matrix::{Error, Kept, Locks, Matrix, Remembering};

mod configuration;
mod path;

pub use path::Placed;

/// The organism: its receptor takes one signal at a time, ordinary or meta,
/// and its body alone changes its Matrix.
pub struct Orchestrate {
    matrix: Mutex<Matrix>,
}

/// Orchestrate is opened on its Matrix.
pub trait Opening: Sized {
    fn open(path: &Path) -> Result<Self, Error>;
}

impl Opening for Orchestrate {
    fn open(path: &Path) -> Result<Self, Error> {
        Ok(Orchestrate {
            matrix: Mutex::new(Matrix::open(path)?),
        })
    }
}

/// What Orchestrate does with a signal: the output it answers, or the Matrix's
/// refusal to remember the change, which leaves nothing changed.
pub trait Operating<Signal> {
    type Answer;
    fn operate(&self, input: &Signal) -> Result<Self::Answer, Error>;
}

impl Operating<Input> for Orchestrate {
    type Answer = Output;

    fn operate(&self, input: &Input) -> Result<Output, Error> {
        let matrix = self.receptor();
        let turn = Turn::recalled(&matrix)?;
        let output = input.answer(&turn);
        turn.remembered(&matrix)?;
        Ok(output)
    }
}

impl Operating<meta::Input> for Orchestrate {
    type Answer = meta::Output;

    fn operate(&self, input: &meta::Input) -> Result<meta::Output, Error> {
        let matrix = self.receptor();
        let turn = Turn::recalled(&matrix)?;
        let output = meta::Answerable::answer(input, &turn);
        turn.remembered(&matrix)?;
        Ok(output)
    }
}

impl Orchestrate {
    /// One signal at a time: a signal waits here while another is answered.
    fn receptor(&self) -> std::sync::MutexGuard<'_, Matrix> {
        self.matrix
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// One signal's turn: the record as it stands while the signal is answered.
pub struct Turn<Record> {
    before: Record,
    record: RefCell<Record>,
}

impl<Record: Kept + Clone + PartialEq> Turn<Record> {
    fn recalled(matrix: &Matrix) -> Result<Self, Error> {
        let before: Record = matrix.recall()?;
        Ok(Turn {
            record: RefCell::new(before.clone()),
            before,
        })
    }

    /// The record is written back only when the signal changed it.
    fn remembered(self, matrix: &Matrix) -> Result<(), Error> {
        let after = self.record.into_inner();
        if after != self.before {
            matrix.remember(after)?;
        }
        Ok(())
    }
}

impl Answering for Turn<Locks> {
    fn lock(&self, request: &LockRequest) -> Result<Lock, Output> {
        if let Some(faulty) = request
            .lock_path_vector
            .iter()
            .find(|path| path.is_faulty())
        {
            return Err(Output::Faulty(faulty.clone()));
        }
        let mut locks = self.record.borrow_mut();
        if let Some(held) = locks.lock_vector.iter().find(|held| {
            held.lock_path_vector.iter().any(|held_path| {
                request
                    .lock_path_vector
                    .iter()
                    .any(|path| path.overlaps(held_path))
            })
        }) {
            return Err(Output::Overlapped(held.clone()));
        }
        let lock_id = LockId(locks.lock_id.0 + 1);
        let lock = Lock {
            lock_id,
            lock_name: request.lock_name.clone(),
            flow_id: request.flow_id.clone(),
            lock_path_vector: request.lock_path_vector.clone(),
            lock_reason: request.lock_reason.clone(),
        };
        locks.lock_vector.push(lock.clone());
        locks.lock_id = lock_id;
        Ok(lock)
    }

    fn give(&self, give: &Give_Data) -> Result<Lock, Output> {
        let mut locks = self.record.borrow_mut();
        let held = locks
            .lock_vector
            .iter_mut()
            .find(|held| held.lock_id == give.lock_id)
            .ok_or(Output::Unknown(give.lock_id))?;
        held.flow_id = give.flow_id.clone();
        Ok(held.clone())
    }

    fn release(&self, lock_id: &LockId) -> Result<Lock, Output> {
        let mut locks = self.record.borrow_mut();
        let position = locks
            .lock_vector
            .iter()
            .position(|held| held.lock_id == *lock_id)
            .ok_or(Output::Unknown(*lock_id))?;
        Ok(locks.lock_vector.remove(position))
    }

    fn release_all(&self, flow_id: &FlowId) -> Result<Vec<Lock>, Output> {
        let mut locks = self.record.borrow_mut();
        let (released, kept) = std::mem::take(&mut locks.lock_vector)
            .into_iter()
            .partition(|held| held.flow_id == *flow_id);
        locks.lock_vector = kept;
        Ok(released)
    }

    fn observe(&self) -> Result<Vec<Lock>, Output> {
        Ok(self.record.borrow().lock_vector.clone())
    }
}
