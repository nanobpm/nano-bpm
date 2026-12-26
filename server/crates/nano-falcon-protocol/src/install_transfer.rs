//! Slicing and atomic reassembly of an intra-cluster `InstallDeployment` too
//! large for one cluster WebSocket frame (#3166).
//!
//! The identity whole-state sync travels as ONE `IdentityChanged` record, so
//! no batching of the event vector can bring it under the frame cap. The
//! sender serializes the whole event vector to JSON once and cuts it with
//! [`slice_json`] into slices that each fit one
//! [`crate::ClientFrame::InstallDeploymentSlice`] frame; the receiver feeds
//! them to a [`Reassembly`], which hands back the complete JSON only on the
//! last slice. Nothing is installed before that, so an interrupted transfer
//! never leaves a partial install; the sender's retry starts a fresh
//! transfer.

/// Bytes reserved in a slice frame for everything other than the slice's
/// escaped bytes (the `type` tag, `corr`, `transfer`, `seq`, `last`,
/// `operationReference` and the JSON punctuation). The widest envelope, with
/// every number at `u64::MAX`/`i64::MIN`, is under 200 bytes.
pub const SLICE_ENVELOPE_BYTES: usize = 1024;

/// Most transfers a receiver keeps in flight at once. A new transfer beyond
/// it evicts the oldest (a sender abandons a transfer only by starting a new
/// one), so a stream of abandoned transfers never grows the receiver.
pub const MAX_PENDING_TRANSFERS: usize = 8;

/// The length of `c` inside a JSON string as `serde_json` writes it.
pub fn json_escaped_len(c: char) -> usize {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{08}' | '\u{0c}' => 2,
        c if (c as u32) < 0x20 => 6,
        c => c.len_utf8(),
    }
}

/// Cuts `json` into slices whose JSON-escaped length is at most `budget`,
/// on char boundaries (so every slice is a valid string) and in order, so
/// their concatenation is `json`. Always at least one slice (an empty input
/// is one empty slice). `None` when `budget` cannot hold even one char.
pub fn slice_json(json: &str, budget: usize) -> Option<Vec<&str>> {
    let mut slices = Vec::new();
    let mut start = 0usize;
    let mut used = 0usize;
    for (i, c) in json.char_indices() {
        let len = json_escaped_len(c);
        if len > budget {
            return None;
        }
        if used.saturating_add(len) > budget {
            slices.push(json.get(start..i)?);
            start = i;
            used = 0;
        }
        used = used.saturating_add(len);
    }
    slices.push(json.get(start..)?);
    Some(slices)
}

/// Why a slice was refused. The transfer it belongs to is dropped, so the
/// sender must start over with a fresh transfer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SliceError {
    /// The slice is not the transfer's next one (lost, duplicated or
    /// reordered), or continues a transfer this receiver does not hold.
    OutOfOrder {
        transfer: u64,
        seq: u64,
        expected: u64,
    },
    /// The reassembled JSON would exceed the receiver's byte bound.
    TooLarge { transfer: u64, limit: usize },
}

impl std::fmt::Display for SliceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SliceError::OutOfOrder {
                transfer,
                seq,
                expected,
            } => write!(
                f,
                "install transfer {transfer}: slice {seq} out of order (expected {expected}); \
                 restart the transfer"
            ),
            SliceError::TooLarge { transfer, limit } => write!(
                f,
                "install transfer {transfer} exceeds the receiver's {limit}-byte bound"
            ),
        }
    }
}

/// How long a transfer may sit without a slice before the receiver forgets
/// it. A healthy sender waits for each slice's reply, so it is never this
/// idle; an abandoned transfer (sender crashed, link dropped mid-transfer)
/// is reclaimed on the next slice the receiver sees, from any transfer.
pub const PENDING_TRANSFER_IDLE: std::time::Duration = std::time::Duration::from_secs(120);

/// One in-flight transfer: the next expected slice, the bytes so far and
/// when it last made progress.
#[derive(Debug)]
struct Pending {
    transfer: u64,
    next: u64,
    json: String,
    touched: std::time::Instant,
}

/// The receiver's in-flight transfers, bounded in count
/// ([`MAX_PENDING_TRANSFERS`]), in idle time ([`PENDING_TRANSFER_IDLE`]) and
/// in AGGREGATE bytes (`max_bytes` across every held transfer, so the
/// receiver never retains more than one maximal install, which it must be
/// able to hold to decode it anyway). A slice that would overflow the
/// aggregate evicts the oldest other transfers first; one transfer alone
/// larger than `max_bytes` is refused.
#[derive(Debug)]
pub struct Reassembly {
    pending: Vec<Pending>,
    max_bytes: usize,
}

impl Reassembly {
    /// An empty reassembly holding at most `max_bytes` across all transfers.
    pub fn new(max_bytes: usize) -> Self {
        Self {
            pending: Vec::new(),
            max_bytes,
        }
    }

    /// Transfers currently held.
    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    /// Bytes currently held across every transfer.
    pub fn held_bytes(&self) -> usize {
        let mut total = 0usize;
        for p in &self.pending {
            total = total.saturating_add(p.json.len());
        }
        total
    }

    /// Appends slice `seq` of `transfer`, received at `now`. `Ok(Some(json))`
    /// completes the transfer (on `last`) and forgets it; `Ok(None)` waits
    /// for more. Slice 0 always (re)starts its transfer; any other slice must
    /// be the transfer's next, or the transfer is dropped. Transfers idle
    /// longer than [`PENDING_TRANSFER_IDLE`] are dropped first.
    pub fn accept(
        &mut self,
        transfer: u64,
        seq: u64,
        bytes: &str,
        last: bool,
        now: std::time::Instant,
    ) -> Result<Option<String>, SliceError> {
        self.pending
            .retain(|p| now.saturating_duration_since(p.touched) <= PENDING_TRANSFER_IDLE);
        let at = self.pending.iter().position(|p| p.transfer == transfer);
        let idx = match (seq, at) {
            (0, Some(i)) => {
                if let Some(p) = self.pending.get_mut(i) {
                    p.next = 0;
                    p.json = String::new();
                }
                i
            }
            (0, None) => {
                if self.pending.len() >= MAX_PENDING_TRANSFERS {
                    self.pending.remove(0);
                }
                self.pending.push(Pending {
                    transfer,
                    next: 0,
                    json: String::new(),
                    touched: now,
                });
                self.pending.len().saturating_sub(1)
            }
            (_, Some(i)) => i,
            (_, None) => {
                return Err(SliceError::OutOfOrder {
                    transfer,
                    seq,
                    expected: 0,
                });
            }
        };
        let Some(p) = self.pending.get(idx) else {
            return Err(SliceError::OutOfOrder {
                transfer,
                seq,
                expected: 0,
            });
        };
        if p.next != seq {
            let expected = p.next;
            self.pending.remove(idx);
            return Err(SliceError::OutOfOrder {
                transfer,
                seq,
                expected,
            });
        }
        let own = p.json.len().saturating_add(bytes.len());
        if own > self.max_bytes {
            self.pending.remove(idx);
            return Err(SliceError::TooLarge {
                transfer,
                limit: self.max_bytes,
            });
        }
        // Make room in the aggregate by evicting the oldest OTHER transfers.
        let mut idx = idx;
        while self.held_bytes().saturating_add(bytes.len()) > self.max_bytes {
            let victim = if idx == 0 { 1 } else { 0 };
            if victim >= self.pending.len() {
                break;
            }
            self.pending.remove(victim);
            if victim < idx {
                idx = idx.saturating_sub(1);
            }
        }
        let Some(p) = self.pending.get_mut(idx) else {
            return Err(SliceError::OutOfOrder {
                transfer,
                seq,
                expected: 0,
            });
        };
        p.json.push_str(bytes);
        p.next = p.next.saturating_add(1);
        p.touched = now;
        if last {
            let done = self.pending.remove(idx);
            return Ok(Some(done.json));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t0() -> std::time::Instant {
        // One fixed instant per thread, so tests that do not exercise
        // expiry never age a transfer.
        thread_local!(static T0: std::time::Instant = std::time::Instant::now());
        T0.with(|t| *t)
    }

    fn escaped(s: &str) -> usize {
        serde_json::to_string(s).unwrap().len() - 2
    }

    #[test]
    fn escaped_len_matches_serde_json_for_every_ascii_and_some_unicode() {
        for c in (0u32..0x80)
            .filter_map(char::from_u32)
            .chain(['é', '€', '😀'])
        {
            assert_eq!(json_escaped_len(c), escaped(&c.to_string()), "{c:?}");
        }
    }

    #[test]
    fn slices_concatenate_back_and_each_fits_the_budget() {
        let json = r#"{"IdentityChanged":{"record":"é€😀\n\t\u0001","x":"\"q\""}}"#.repeat(50);
        for budget in [6usize, 7, 13, 64, 1000, 1 << 20] {
            let slices = slice_json(&json, budget).unwrap();
            assert_eq!(slices.concat(), json, "budget {budget}");
            for s in &slices {
                assert!(escaped(s) <= budget, "budget {budget}: {s:?}");
            }
        }
        assert_eq!(slice_json("", 10).unwrap(), vec![""]);
        assert!(
            slice_json("\u{0001}", 5).is_none(),
            "a char wider than the budget"
        );
    }

    #[test]
    fn reassembly_completes_only_on_the_last_slice() {
        let mut r = Reassembly::new(1 << 20);
        assert_eq!(r.accept(7, 0, "ab", false, t0()), Ok(None));
        assert_eq!(r.accept(9, 0, "x", false, t0()), Ok(None));
        assert_eq!(r.accept(7, 1, "cd", false, t0()), Ok(None));
        assert_eq!(
            r.accept(7, 2, "e", true, t0()),
            Ok(Some("abcde".to_string()))
        );
        assert_eq!(r.pending(), 1, "the other transfer is still held");
        assert_eq!(r.accept(9, 1, "y", true, t0()), Ok(Some("xy".to_string())));
        assert_eq!(r.pending(), 0);
    }

    #[test]
    fn a_gap_or_duplicate_drops_the_transfer_and_slice_zero_restarts_it() {
        let mut r = Reassembly::new(1 << 20);
        r.accept(1, 0, "a", false, t0()).unwrap();
        assert!(matches!(
            r.accept(1, 2, "c", true, t0()),
            Err(SliceError::OutOfOrder { expected: 1, .. })
        ));
        assert_eq!(r.pending(), 0, "nothing partial survives");
        assert!(r.accept(1, 1, "b", true, t0()).is_err(), "unknown transfer");
        r.accept(1, 0, "a", false, t0()).unwrap();
        r.accept(1, 0, "z", false, t0()).unwrap();
        assert_eq!(r.accept(1, 1, "b", true, t0()), Ok(Some("zb".to_string())));
    }

    #[test]
    fn reassembly_is_bounded_in_bytes_and_transfers() {
        let mut r = Reassembly::new(4);
        r.accept(1, 0, "abc", false, t0()).unwrap();
        assert!(matches!(
            r.accept(1, 1, "de", true, t0()),
            Err(SliceError::TooLarge { limit: 4, .. })
        ));
        assert_eq!(r.pending(), 0);
        for t in 0..(MAX_PENDING_TRANSFERS as u64 + 3) {
            r.accept(t, 0, "", false, t0()).unwrap();
        }
        assert_eq!(r.pending(), MAX_PENDING_TRANSFERS);
        assert!(
            r.accept(0, 1, "", true, t0()).is_err(),
            "oldest was evicted"
        );
    }

    #[test]
    fn the_byte_bound_is_aggregate_across_transfers() {
        let mut r = Reassembly::new(6);
        r.accept(1, 0, "aaa", false, t0()).unwrap();
        r.accept(2, 0, "bbb", false, t0()).unwrap();
        assert_eq!(r.held_bytes(), 6);
        // A third transfer must not grow the receiver past the bound: the
        // oldest other transfer is evicted to make room.
        r.accept(3, 0, "cc", false, t0()).unwrap();
        assert!(r.held_bytes() <= 6, "held {}", r.held_bytes());
        assert!(r.accept(1, 1, "a", true, t0()).is_err(), "oldest evicted");
        assert_eq!(r.accept(3, 1, "c", true, t0()), Ok(Some("ccc".to_string())));
        // Growing the newest transfer evicts older ones too, never itself.
        let mut r = Reassembly::new(6);
        r.accept(1, 0, "aaaa", false, t0()).unwrap();
        r.accept(2, 0, "b", false, t0()).unwrap();
        assert_eq!(
            r.accept(2, 1, "bbbbb", true, t0()),
            Ok(Some("bbbbbb".to_string()))
        );
        assert_eq!(r.pending(), 0);
    }

    #[test]
    fn an_idle_transfer_is_reclaimed() {
        let mut r = Reassembly::new(1 << 20);
        r.accept(1, 0, "abandoned", false, t0()).unwrap();
        let later = t0() + PENDING_TRANSFER_IDLE + std::time::Duration::from_secs(1);
        r.accept(2, 0, "x", false, later).unwrap();
        assert_eq!(r.pending(), 1, "the abandoned transfer is gone");
        assert_eq!(r.held_bytes(), 1);
        assert!(r.accept(1, 1, "y", true, later).is_err());
        // A transfer making progress within the idle window is kept.
        let soon = later + PENDING_TRANSFER_IDLE;
        assert_eq!(r.accept(2, 1, "y", true, soon), Ok(Some("xy".to_string())));
    }
}
