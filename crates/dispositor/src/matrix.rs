//! Nonblocking local admission, not an execution queue. Stasis persists all
//! deferred work, due times, recovery and attempt state.
use crate::{
    contracts::keryx::{MatrixPair, PairIdentity},
    sdk::error,
};
use stasis::domain::errors::Result;
use std::{collections::HashMap, sync::Mutex};

#[derive(Default)]
pub(crate) struct Lanes(Mutex<HashMap<PairIdentity, usize>>);

impl Lanes {
    pub fn try_enter(&self, pair: &MatrixPair) -> Result<Option<Lane<'_>>> {
        let mut active = self
            .0
            .lock()
            .map_err(|_| error("matrix admission unavailable"))?;
        // During a revision handoff, do not increase occupancy beyond the
        // smaller of the incoming and currently executing revisions' limits.
        let limit = pair.max_parallel_jobs as usize;
        if active.len() >= limit
            || active.values().any(|&cap| active.len() >= cap)
            || active.contains_key(&pair.identity)
        {
            return Ok(None);
        }
        active.insert(pair.identity.clone(), limit);
        Ok(Some(Lane {
            lanes: self,
            pair: pair.identity.clone(),
        }))
    }
}

pub(crate) struct Lane<'a> {
    lanes: &'a Lanes,
    pair: PairIdentity,
}
impl Drop for Lane<'_> {
    fn drop(&mut self) {
        if let Ok(mut active) = self.lanes.0.lock() {
            active.remove(&self.pair);
        }
    }
}
