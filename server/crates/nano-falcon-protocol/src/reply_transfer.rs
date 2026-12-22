//! Size-bounded transfer of a committed peer reply (#3690).
//!
//! A forwarded write (`ForwardCreate`, `ForwardInstanceLessCreate`, …) is
//! answered with one [`ServerFrame::CommandResult`] once it committed. Its
//! body (a decision's output and audit, a created instance's variables) can
//! exceed the requesting node's cluster WebSocket message limit, which would
//! drop the connection AFTER the commit and leave the caller with an unknown
//! outcome. The replying node therefore cuts any reply that does not fit one
//! message into [`ServerFrame::CommandResultSlice`] frames ([`slice_reply`]),
//! from the already-committed result (never re-evaluating), and the
//! requesting node reassembles them ([`ReplyReassembly`]) into exactly the
//! `{status, body}` a single `CommandResult` would have carried.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ServerFrame;
use crate::install_transfer::{SLICE_ENVELOPE_BYTES, slice_json};

/// The reply a slice transfer carries: a `CommandResult` without its `corr`
/// (every slice frame carries that).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ReplyPayload {
    status: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    body: Option<Value>,
}

/// The frames that deliver `{status, body}` for `corr` to a peer whose
/// WebSocket messages are capped at `cap` bytes: one `CommandResult` when it
/// fits, else in-order `CommandResultSlice` frames each of which fits.
/// `Err` only when `cap` cannot hold even one slice envelope.
pub fn slice_reply(
    corr: u64,
    status: u16,
    body: Option<Value>,
    cap: usize,
) -> Result<Vec<ServerFrame>, String> {
    // One `CommandResult` whenever its actual serialized frame fits: an older
    // peer that ignores slices still gets every reply it could receive before.
    let single = ServerFrame::CommandResult { corr, status, body };
    let single_len = serde_json::to_string(&single)
        .map_err(|e| format!("reply not encodable: {e}"))?
        .len();
    if single_len <= cap {
        return Ok(vec![single]);
    }
    let ServerFrame::CommandResult { status, body, .. } = single else {
        return Err("reply frame changed shape".to_string());
    };
    let payload = ReplyPayload { status, body };
    let json = serde_json::to_string(&payload).map_err(|e| format!("reply not encodable: {e}"))?;
    let budget = cap.saturating_sub(SLICE_ENVELOPE_BYTES);
    let slices = slice_json(&json, budget)
        .filter(|_| budget > 0)
        .ok_or_else(|| format!("peer message cap {cap} cannot hold a reply slice"))?;
    let n = slices.len();
    let mut frames = Vec::with_capacity(n);
    for (i, bytes) in slices.into_iter().enumerate() {
        frames.push(ServerFrame::CommandResultSlice {
            corr,
            seq: u64::try_from(i).unwrap_or(u64::MAX),
            bytes: bytes.to_string(),
            last: i.saturating_add(1) == n,
        });
    }
    Ok(frames)
}

/// Why a reply slice was refused. The reply is dropped; the request it
/// answers should fail (its outcome is then unknown to the caller).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplySliceError {
    /// The slice is not the reply's next one.
    OutOfOrder { corr: u64, seq: u64, expected: u64 },
    /// The reassembled reply would exceed the receiver's byte bound.
    TooLarge { corr: u64, limit: usize },
    /// The reassembled reply is not a `{status, body}` JSON object.
    Undecodable { corr: u64, error: String },
}

impl std::fmt::Display for ReplySliceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OutOfOrder {
                corr,
                seq,
                expected,
            } => write!(
                f,
                "reply {corr}: slice {seq} out of order (expected {expected})"
            ),
            Self::TooLarge { corr, limit } => {
                write!(f, "reply {corr}: exceeds the {limit}-byte reassembly bound")
            }
            Self::Undecodable { corr, error } => {
                write!(
                    f,
                    "reply {corr}: reassembled reply does not decode: {error}"
                )
            }
        }
    }
}

impl std::error::Error for ReplySliceError {}

/// A requesting node's partially received sliced replies, keyed by `corr`.
/// Each reply is bounded by `max_bytes`; the owner calls
/// [`retain`](Self::retain) to forget replies whose request is gone (timed
/// out or cancelled), so abandoned replies never accumulate.
#[derive(Debug)]
pub struct ReplyReassembly {
    pending: HashMap<u64, (u64, String)>,
    max_bytes: usize,
}

impl ReplyReassembly {
    /// An empty reassembly holding at most `max_bytes` per reply.
    pub fn new(max_bytes: usize) -> Self {
        Self {
            pending: HashMap::new(),
            max_bytes,
        }
    }

    /// Replies currently held.
    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    /// Keeps only the replies whose `corr` satisfies `keep`.
    pub fn retain(&mut self, mut keep: impl FnMut(u64) -> bool) {
        self.pending.retain(|corr, _| keep(*corr));
    }

    /// Appends slice `seq` of reply `corr`. `Ok(Some((status, body)))`
    /// completes the reply (on `last`) and forgets it; `Ok(None)` waits for
    /// more. Slice 0 (re)starts the reply; any other slice must be its next,
    /// or the reply is dropped.
    pub fn accept(
        &mut self,
        corr: u64,
        seq: u64,
        bytes: &str,
        last: bool,
    ) -> Result<Option<(u16, Option<Value>)>, ReplySliceError> {
        if seq == 0 {
            self.pending.insert(corr, (0, String::new()));
        }
        let Some((next, json)) = self.pending.get_mut(&corr) else {
            return Err(ReplySliceError::OutOfOrder {
                corr,
                seq,
                expected: 0,
            });
        };
        if *next != seq {
            let expected = *next;
            self.pending.remove(&corr);
            return Err(ReplySliceError::OutOfOrder {
                corr,
                seq,
                expected,
            });
        }
        if json.len().saturating_add(bytes.len()) > self.max_bytes {
            self.pending.remove(&corr);
            return Err(ReplySliceError::TooLarge {
                corr,
                limit: self.max_bytes,
            });
        }
        json.push_str(bytes);
        *next = next.saturating_add(1);
        if !last {
            return Ok(None);
        }
        let Some((_, json)) = self.pending.remove(&corr) else {
            return Ok(None);
        };
        let payload: ReplyPayload =
            serde_json::from_str(&json).map_err(|e| ReplySliceError::Undecodable {
                corr,
                error: e.to_string(),
            })?;
        Ok(Some((payload.status, payload.body)))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// #3690: a reply whose actual `CommandResult` frame fits the cap is
    /// never sliced (older peers ignore slices), even within the slice
    /// envelope allowance of the cap; one byte over, it is.
    #[test]
    fn near_cap_reply_fitting_one_frame_is_not_sliced() {
        let body = Value::String("a".repeat(3500));
        let frame = ServerFrame::CommandResult {
            corr: 7,
            status: 200,
            body: Some(body.clone()),
        };
        let len = serde_json::to_string(&frame).unwrap().len();
        let exact = slice_reply(7, 200, Some(body.clone()), len).unwrap();
        assert_eq!(exact.len(), 1);
        assert_eq!(
            serde_json::to_string(&exact[0]).unwrap(),
            serde_json::to_string(&frame).unwrap()
        );
        let over = slice_reply(7, 200, Some(body), len - 1).unwrap();
        assert!(over.len() > 1);
        assert!(
            over.iter()
                .all(|f| matches!(f, ServerFrame::CommandResultSlice { .. }))
        );
    }

    fn big_body(n: usize) -> Value {
        json!({
            "output": "x\"\\é\n".repeat(n),
            "audit": (0..n).map(|i| json!({"i": i, "s": "ü\"q"})).collect::<Vec<_>>(),
        })
    }

    fn reassemble(frames: Vec<ServerFrame>) -> (u16, Option<Value>) {
        let mut r = ReplyReassembly::new(usize::MAX);
        let mut out = None;
        for f in frames {
            match f {
                ServerFrame::CommandResultSlice {
                    corr,
                    seq,
                    bytes,
                    last,
                } => {
                    if let Some(done) = r.accept(corr, seq, &bytes, last).unwrap() {
                        assert!(out.is_none());
                        out = Some(done);
                    }
                }
                other => panic!("unexpected frame {other:?}"),
            }
        }
        assert_eq!(r.pending(), 0);
        out.unwrap()
    }

    #[test]
    fn a_reply_that_fits_is_one_command_result() {
        let frames = slice_reply(7, 200, Some(json!({"a": 1})), 64 * 1024).unwrap();
        assert!(matches!(
            frames.as_slice(),
            [ServerFrame::CommandResult {
                corr: 7,
                status: 200,
                body: Some(_)
            }]
        ));
    }

    /// The defect class (#3690): no frame a committed reply is sent as may
    /// exceed the peer's message cap, and the slices must reassemble to the
    /// exact reply, across caps and body sizes.
    #[test]
    fn every_frame_fits_the_cap_and_reassembles_exactly() {
        for cap in [SLICE_ENVELOPE_BYTES + 7, 2048, 4096, 10_000] {
            for n in [0usize, 1, 50, 400, 3000] {
                let body = big_body(n);
                let frames = slice_reply(9, 201, Some(body.clone()), cap).unwrap();
                for f in &frames {
                    let len = serde_json::to_string(f).unwrap().len();
                    assert!(len <= cap, "frame of {len} bytes exceeds cap {cap}");
                }
                let got = match frames.as_slice() {
                    [ServerFrame::CommandResult { status, body, .. }] => (*status, body.clone()),
                    _ => reassemble(frames),
                };
                assert_eq!(got, (201, Some(body)));
            }
        }
    }

    #[test]
    fn a_cap_below_the_envelope_is_refused() {
        assert!(slice_reply(1, 200, Some(big_body(400)), SLICE_ENVELOPE_BYTES).is_err());
    }

    #[test]
    fn out_of_order_and_oversize_slices_drop_the_reply() {
        let mut r = ReplyReassembly::new(8);
        assert!(r.accept(1, 0, "{\"st", false).unwrap().is_none());
        assert!(matches!(
            r.accept(1, 2, "x", false),
            Err(ReplySliceError::OutOfOrder { expected: 1, .. })
        ));
        assert_eq!(r.pending(), 0);
        assert!(matches!(
            r.accept(2, 1, "x", true),
            Err(ReplySliceError::OutOfOrder { expected: 0, .. })
        ));
        r.accept(3, 0, "12345", false).unwrap();
        assert!(matches!(
            r.accept(3, 1, "6789", true),
            Err(ReplySliceError::TooLarge { .. })
        ));
        assert_eq!(r.pending(), 0);
        r.accept(4, 0, "ab", false).unwrap();
        r.accept(5, 0, "ab", false).unwrap();
        r.retain(|c| c == 5);
        assert_eq!(r.pending(), 1);
        assert!(matches!(
            r.accept(5, 1, "c", true),
            Err(ReplySliceError::Undecodable { .. })
        ));
    }
}
