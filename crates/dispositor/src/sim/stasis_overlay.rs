//! Included only by the explicit lab workspace overlay, where both Dispositor
//! and stasis-sim resolve the same Stasis source identity. Never a production dep.
use super::*;
use stasis_sim::SimClock;

impl LabClock for SimClock {
    fn advance_ms(&self, ms: i64) {
        assert_eq!(ms % 1000, 0);
        self.advance(ms / 1000);
    }
}

#[tokio::test]
async fn shared_stasis_clock_replay() {
    let trace =
        replay(|| SimClock::starting_at(DateTime::from_timestamp_millis(EPOCH_MS).unwrap())).await;
    let line = serde_json::to_string(&trace).unwrap();
    let digest = stasis_sim::trace_hash(&[line]);
    artifact("stasis-trace-hash.json", &json!({"sha256":digest}));
    println!("Stasis normalized trace hash: {digest}");
}
