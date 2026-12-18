use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

pub const CLAIM_LATENCY_BOUNDARIES: &[f64] = &[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0];

struct RunMetrics {
    in_flight: AtomicI64,
    enqueued_total: AtomicU64,
    claimed_total: AtomicU64,
    lease_lost_total: AtomicU64,
    reaper_unclaims_total: AtomicU64,
    claim_hist: Mutex<Histogram>,
}

struct Histogram {
    buckets: Vec<u64>,
    sum_sec: f64,
    count: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: vec![0; CLAIM_LATENCY_BOUNDARIES.len() + 1],
            sum_sec: 0.0,
            count: 0,
        }
    }
}

fn global() -> &'static RunMetrics {
    static M: OnceLock<RunMetrics> = OnceLock::new();
    M.get_or_init(|| RunMetrics {
        in_flight: AtomicI64::new(0),
        enqueued_total: AtomicU64::new(0),
        claimed_total: AtomicU64::new(0),
        lease_lost_total: AtomicU64::new(0),
        reaper_unclaims_total: AtomicU64::new(0),
        claim_hist: Mutex::new(Histogram::default()),
    })
}

pub fn inc_in_flight() {
    global().in_flight.fetch_add(1, Ordering::Relaxed);
}

pub fn dec_in_flight() {
    global().in_flight.fetch_sub(1, Ordering::Relaxed);
}

pub fn inc_enqueued() {
    global().enqueued_total.fetch_add(1, Ordering::Relaxed);
}

pub fn record_claimed(latency_sec: f64) {
    let m = global();
    m.claimed_total.fetch_add(1, Ordering::Relaxed);
    if let Ok(mut h) = m.claim_hist.lock() {
        h.count += 1;
        h.sum_sec += latency_sec.max(0.0);
        for (i, b) in CLAIM_LATENCY_BOUNDARIES.iter().enumerate() {
            if latency_sec <= *b {
                h.buckets[i] += 1;
            }
        }
        let last = h.buckets.len() - 1;
        h.buckets[last] += 1;
    }
}

pub fn inc_lease_lost() {
    global().lease_lost_total.fetch_add(1, Ordering::Relaxed);
}

pub fn inc_reaper_unclaims(n: u64) {
    global()
        .reaper_unclaims_total
        .fetch_add(n, Ordering::Relaxed);
}

#[derive(Debug, Clone)]
pub struct RunMetricsSnapshot {
    pub in_flight: i64,
    pub enqueued_total: u64,
    pub claimed_total: u64,
    pub lease_lost_total: u64,
    pub reaper_unclaims_total: u64,
    pub claim_latency_boundaries: &'static [f64],
    pub claim_latency_buckets: Vec<u64>,
    pub claim_latency_sum_sec: f64,
    pub claim_latency_count: u64,
}

pub fn get_run_metrics() -> RunMetricsSnapshot {
    let m = global();
    let h = m.claim_hist.lock().unwrap();
    RunMetricsSnapshot {
        in_flight: m.in_flight.load(Ordering::Relaxed),
        enqueued_total: m.enqueued_total.load(Ordering::Relaxed),
        claimed_total: m.claimed_total.load(Ordering::Relaxed),
        lease_lost_total: m.lease_lost_total.load(Ordering::Relaxed),
        reaper_unclaims_total: m.reaper_unclaims_total.load(Ordering::Relaxed),
        claim_latency_boundaries: CLAIM_LATENCY_BOUNDARIES,
        claim_latency_buckets: h.buckets.clone(),
        claim_latency_sum_sec: h.sum_sec,
        claim_latency_count: h.count,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_and_histogram_track_claims() {
        let before = get_run_metrics();
        inc_in_flight();
        inc_in_flight();
        dec_in_flight();
        inc_enqueued();
        inc_lease_lost();
        inc_reaper_unclaims(3);
        record_claimed(0.03); // buckets 0..=1 (<=0.05)
        record_claimed(7.5); // no finite boundary, only +inf bucket
        record_claimed(-1.0); // clamped to 0 for sum, still counts
        let after = get_run_metrics();
        // Global counters shared across tests: assert deltas, not absolutes.
        assert_eq!(after.in_flight, before.in_flight + 1);
        assert_eq!(after.enqueued_total, before.enqueued_total + 1);
        assert_eq!(after.lease_lost_total, before.lease_lost_total + 1);
        assert_eq!(
            after.reaper_unclaims_total,
            before.reaper_unclaims_total + 3
        );
        assert_eq!(after.claimed_total, before.claimed_total + 3);
        assert_eq!(after.claim_latency_count, before.claim_latency_count + 3);
        let bucket_delta =
            |i: usize| after.claim_latency_buckets[i] - before.claim_latency_buckets[i];
        assert_eq!(bucket_delta(0), 1, "only the negative sample is <= 0.01");
        assert_eq!(
            bucket_delta(1),
            2,
            "0.03 and the negative sample are <= 0.05"
        );
        assert_eq!(
            *after.claim_latency_buckets.last().unwrap()
                - *before.claim_latency_buckets.last().unwrap(),
            3
        );
        assert!((after.claim_latency_sum_sec - before.claim_latency_sum_sec - 7.53).abs() < 1e-9);
        assert_eq!(after.claim_latency_boundaries, CLAIM_LATENCY_BOUNDARIES);
        assert_eq!(
            after.claim_latency_buckets.len(),
            CLAIM_LATENCY_BOUNDARIES.len() + 1
        );
    }
}
