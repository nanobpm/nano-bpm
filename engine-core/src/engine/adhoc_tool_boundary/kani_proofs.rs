//! Kani harnesses for the pure ad-hoc tool-boundary kernels (#632). See
//! `formal/kani/README.md`.
use super::*;

const N: usize = 4;

/// Over every 4-member active set: the chosen member is in bounds, dead,
/// minted before the inner instance, and no other qualifying member is newer;
/// `None` only when no member qualifies.
#[kani::proof]
#[kani::unwind(6)]
fn interrupted_tool_picks_newest_dead_member() {
    let members: [u64; N] = kani::any();
    let live: [bool; N] = kani::any();
    let inner: u64 = kani::any();
    let got = interrupted_tool(&members, &live, inner);
    let mut j = 0;
    while j < N {
        let qualifies = members[j] < inner && !live[j];
        match got {
            Some(i) => {
                assert!(i < N);
                assert!(members[i] < inner && !live[i]);
                assert!(!qualifies || members[j] <= members[i]);
            }
            None => assert!(!qualifies),
        }
        j += 1;
    }
    kani::cover!(got.is_some());
    kani::cover!(got.is_none());
}

/// The release decision retains exactly on a blocking incident or a pending
/// sibling path, and defers behind replacements exactly when the path
/// continues otherwise.
#[kani::proof]
fn dead_tool_release_is_consistent() {
    let blocking: bool = kani::any();
    let pending: bool = kani::any();
    let continues: bool = kani::any();
    let d = dead_tool_release(blocking, pending, continues);
    assert_eq!(d == DeadToolRelease::Retain, blocking || pending);
    assert_eq!(
        d == DeadToolRelease::AfterReplacements,
        !blocking && !pending && continues
    );
    kani::cover!(d == DeadToolRelease::Now);
}
