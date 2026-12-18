use std::sync::atomic::{AtomicBool, Ordering};

/// Leader election interface for the scheduler role.
pub trait Elector: Send + Sync {
    fn is_leader(&self) -> bool;
}

/// Single-binary / local-dev elector that always holds leadership.
pub struct AlwaysLeader;

impl Elector for AlwaysLeader {
    fn is_leader(&self) -> bool {
        true
    }
}

/// Toggleable elector backed by an atomic flag (for K8s Lease / tests).
pub struct AtomicElector {
    leader: AtomicBool,
}

impl AtomicElector {
    pub fn new(initial: bool) -> Self {
        Self {
            leader: AtomicBool::new(initial),
        }
    }

    pub fn set_leader(&self, v: bool) {
        self.leader.store(v, Ordering::SeqCst);
    }
}

impl Elector for AtomicElector {
    fn is_leader(&self) -> bool {
        self.leader.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn always_leader_and_atomic_toggle() {
        assert!(AlwaysLeader.is_leader());
        let atomic = AtomicElector::new(false);
        assert!(!atomic.is_leader());
        atomic.set_leader(true);
        assert!(atomic.is_leader());
        atomic.set_leader(false);
        assert!(!atomic.is_leader());
        assert!(AtomicElector::new(true).is_leader());
    }
}
