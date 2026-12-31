//! How the cluster began, as far as the other members say (#4337, M3).
//!
//! A member that lost its disk could vote again without its log. In a cluster that
//! grew it must not. Its own settings do not say that the cluster grew, because
//! `NANOBPMN_GROW` can be unset afterwards, so the others must.
//!
//! A member with a layout file learns it in [`LayoutGroup`](super::LayoutGroup). A
//! clustered member without one, such as a node that runs in memory, uses an
//! [`OriginWatch`].

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use super::{
    AskError, FORMING_PAUSE, HELLO_TIMEOUT, Hello, LayoutRequest, LayoutTransport, SETTLED_PAUSE,
    to_wire,
};

/// What the other members said about how the cluster began.
#[derive(Default)]
struct Known {
    /// Some member knows that the cluster grew, or can.
    grew: bool,
    /// The members that said that they know of no growth.
    fixed: BTreeSet<u32>,
}

#[derive(Default)]
pub(super) struct Origin(Mutex<Known>);

impl Origin {
    /// Whether a member without the record may answer `sender`: it said that it
    /// knows of no growth, and no other member knows of one.
    pub(super) fn admits(&self, sender: u32) -> bool {
        let known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        !known.grew && known.fixed.contains(&sender)
    }

    fn grew(&self) -> bool {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).grew
    }

    /// Remembers what `hello` says about how the cluster began.
    pub(super) fn note(&self, hello: &Hello) {
        let grew = match &hello.record {
            // A cluster that grew keeps the record of its first member.
            Some(record) => record.members.len() == 1,
            None => hello.grow.is_some(),
        };
        let mut known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if grew {
            known.grew = true;
        } else {
            known.fixed.insert(hello.member);
        }
    }

    pub(super) fn note_no_layout(&self, member: u32) {
        let mut known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        known.fixed.insert(member);
    }

    /// Sends `hello` to the members `ids` at the same time, and remembers what each
    /// answer says at once: a member that is down holds up the others' result.
    pub(super) async fn ask(
        &self,
        transport: &dyn LayoutTransport,
        hello: Hello,
        ids: impl Iterator<Item = u32>,
    ) -> Result<Vec<Hello>, String> {
        let request = to_wire(&LayoutRequest::Hello(hello))?;
        let asks = ids.map(|id| {
            let request = request.clone();
            async move {
                let answer = transport.request(id, request, HELLO_TIMEOUT).await;
                if let Err(AskError::NoLayout(_)) = answer {
                    self.note_no_layout(id);
                }
                let hello: Hello = serde_json::from_value(answer.ok()?).ok()?;
                if hello.member != id {
                    return None;
                }
                self.note(&hello);
                Some(hello)
            }
        });
        let hellos = futures_util::future::join_all(asks).await;
        Ok(hellos.into_iter().flatten().collect())
    }
}

/// Learns how the cluster began, for a member without a layout file. It has no part
/// in the layout group.
pub struct OriginWatch {
    member: u32,
    /// The number of members in this member's settings.
    members: usize,
    transport: Arc<dyn LayoutTransport>,
    origin: Origin,
}

impl OriginWatch {
    pub fn new(member: u32, members: usize, transport: Arc<dyn LayoutTransport>) -> Self {
        Self {
            member,
            members,
            transport,
            origin: Origin::default(),
        }
    }

    /// Whether this member may answer the Raft messages that `sender` sends for a
    /// partition. It starts without a log each time, so in a cluster that grew it
    /// never may (M3).
    pub fn admits_partitions(&self, sender: u32) -> bool {
        self.origin.admits(sender)
    }

    /// Asks the others until one of them knows that the cluster grew. That is final.
    pub async fn run(&self) {
        loop {
            self.step().await;
            if self.origin.grew() {
                tracing::error!(
                    "this member has no data directory, and the cluster grew from one node. It \
                     gets no vote and no data. Start it with its own data directory \
                     (NANOBPMN_DATA_DIR)"
                );
                return;
            }
            let mut others = self.others();
            let pause = if others.all(|id| self.origin.admits(id)) {
                SETTLED_PAUSE
            } else {
                FORMING_PAUSE
            };
            tokio::time::sleep(pause).await;
        }
    }

    fn others(&self) -> impl Iterator<Item = u32> + use<> {
        let me = self.member;
        (0u32..).take(self.members).filter(move |id| *id != me)
    }

    #[cfg(test)]
    pub(super) fn origin(&self) -> &Origin {
        &self.origin
    }

    pub(super) async fn step(&self) {
        // It holds nothing and offers nothing, so no member counts on it.
        let hello = Hello {
            member: self.member,
            directory_id: String::new(),
            draft: None,
            record: None,
            blocked: None,
            joined: Vec::new(),
            grow: None,
        };
        let asked = self.origin.ask(&*self.transport, hello, self.others());
        if let Err(e) = asked.await {
            tracing::warn!("cannot ask the other members how the cluster began: {e}");
        }
    }
}
