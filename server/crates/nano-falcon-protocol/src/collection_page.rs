//! Byte-bounded pagination of intra-cluster collection frames (#3374).
//!
//! A gateway that collects a cluster-wide key set (`ListDefinitionInstances`,
//! `ListDecisionRequirementsEvaluations`, `ListDecisionEvaluations`) asks each
//! owner for its keys. Sent in one WebSocket message, an owner's answer can
//! exceed the peer channel's `max_cluster_ws_message_bytes()`, so the
//! collection would fail on every call despite healthy owners. This module is
//! the ONE implementation of the fix for that class of frame:
//!
//! - the owner answers one page at a time with [`page_keys`]: its keys sorted
//!   ascending, strictly after the request's cursor, cut so the page's JSON
//!   stays within a byte budget ([`collection_page_budget`]);
//! - the gateway walks the pages with [`collect_paged`], which reports success
//!   only once the last page (no `next` cursor) arrived, and fails closed on
//!   any failed or malformed page — never a partial collection.
//!
//! The cursor is the last key of the previous page, so a page never repeats or
//! skips a key of a stable listing.

use std::future::Future;

use serde::{Deserialize, Serialize};

/// The paging request a gateway attaches to a collection frame. Its presence
/// asks the owner for a [`CollectionPage`] reply instead of the legacy bare
/// key array. Only sent to an owner advertising
/// [`crate::cluster_join::FEATURE_PAGED_COLLECTION`].
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub struct CollectionPageRequest {
    /// Answer only keys strictly greater than this (the `next` cursor of the
    /// previous page); absent for the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<u64>,
    /// The gateway's own WebSocket receive limit, in bytes. The owner sizes
    /// the page to the smaller of this and its own limit, so a gateway with a
    /// smaller cap than the owner still receives frames it can accept. Absent
    /// from an older gateway: the owner then uses its own limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

/// One page of an owner's answer to a paged collection frame (the 200
/// `CommandResult` body).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CollectionPage {
    /// This page's keys, ascending, all greater than the request's `after`.
    pub keys: Vec<u64>,
    /// The cursor of the next page, or absent when this is the last page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<u64>,
}

/// Bytes reserved in a reply message for the frame envelope (`type`, `corr`,
/// `status`, the page's own field names).
const PAGE_ENVELOPE_BYTES: usize = 1024;

/// The byte budget for a page's keys, given the peer channel's WebSocket
/// message limit: the limit minus the envelope, halved for headroom. Always
/// at least one maximal key, so a page always makes progress.
pub fn collection_page_budget(ws_message_bytes: usize) -> usize {
    (ws_message_bytes.saturating_sub(PAGE_ENVELOPE_BYTES) / 2).max(MAX_KEY_JSON_BYTES)
}

/// The owner side's page budget for `req`: sized to the smaller of the
/// owner's own WebSocket message limit and the gateway's advertised receive
/// limit (`req.max_bytes`), so the reply fits both ends of the link.
pub fn request_page_budget(own_ws_message_bytes: usize, req: &CollectionPageRequest) -> usize {
    let gateway = req
        .max_bytes
        .map_or(usize::MAX, |b| usize::try_from(b).unwrap_or(usize::MAX));
    collection_page_budget(own_ws_message_bytes.min(gateway))
}

/// The JSON length of the widest `u64` plus its separator.
const MAX_KEY_JSON_BYTES: usize = 21;

/// The JSON length of `key` in an array, including its `,` separator.
fn key_json_bytes(key: u64) -> usize {
    let mut digits = 1usize;
    let mut rest = key / 10;
    while rest > 0 {
        digits += 1;
        rest /= 10;
    }
    digits + 1
}

/// The owner side: the page of `keys` (in any order, duplicates allowed)
/// strictly after `after`, ascending, whose JSON fits `budget_bytes`. A page
/// always holds at least one key when any remain, so a walk terminates. `next`
/// is the page's last key when more keys remain.
pub fn page_keys(
    keys: impl IntoIterator<Item = u64>,
    after: Option<u64>,
    budget_bytes: usize,
) -> CollectionPage {
    let (items, next) = page_by_key(
        keys.into_iter().map(|k| (k, ())).collect(),
        after,
        budget_bytes,
        |key, ()| key_json_bytes(key),
    );
    CollectionPage {
        keys: items.into_iter().map(|(k, ())| k).collect(),
        next,
    }
}

/// One fact of a paged fact collection (`CollectInstanceFacts`, #3411): the
/// fact's JSON and the key it is unique and ordered by, which is the page
/// cursor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct KeyedFact {
    /// The fact's key (its cursor; facts are unique by key).
    pub key: u64,
    /// The fact itself.
    pub fact: serde_json::Value,
}

/// One page of an owner's answer to a paged fact collection (the 200
/// `CommandResult` body), the fact analogue of [`CollectionPage`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FactPage {
    /// This page's facts, ascending by key, all keys greater than the
    /// request's `after`.
    pub facts: Vec<KeyedFact>,
    /// The cursor of the next page, or absent when this is the last page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<u64>,
}

/// The JSON length of `fact` in an array, including its `,` separator.
fn fact_json_bytes(fact: &KeyedFact) -> usize {
    serde_json::to_vec(fact).map_or(usize::MAX, |v| v.len().saturating_add(1))
}

/// A single fact whose JSON alone exceeds the page budget, so no page can
/// carry it within the peer message limit (#3411 review).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OversizedFact {
    /// The fact's key.
    pub key: u64,
    /// The fact's JSON length, in bytes (with its array brackets).
    pub bytes: usize,
    /// The page budget it exceeds.
    pub budget_bytes: usize,
}

impl std::fmt::Display for OversizedFact {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "instance fact {} is {} bytes, over the {}-byte collection page budget",
            self.key, self.bytes, self.budget_bytes
        )
    }
}

/// The owner side of a fact collection: [`page_keys`] for keyed facts. The
/// page holds the facts (first one kept per key) strictly after `after`,
/// ascending by key, whose JSON fits `budget_bytes` — always at least one
/// when any remain. Unlike a key, a fact has no size bound, so a fact whose
/// JSON alone exceeds the budget fails the page with [`OversizedFact`]
/// rather than sending a frame that overflows the peer message limit
/// (which would disconnect the peer on every attempt).
pub fn page_facts(
    facts: Vec<KeyedFact>,
    after: Option<u64>,
    budget_bytes: usize,
) -> Result<FactPage, OversizedFact> {
    let (items, next) = page_by_key(
        facts.into_iter().map(|f| (f.key, f)).collect(),
        after,
        budget_bytes,
        |_, fact| fact_json_bytes(fact),
    );
    if let Some((key, first)) = items.first() {
        // `[` + fact + `]`: the separator counted by `fact_json_bytes`
        // stands in for one bracket.
        let bytes = fact_json_bytes(first).saturating_add(1);
        if bytes > budget_bytes {
            return Err(OversizedFact {
                key: *key,
                bytes,
                budget_bytes,
            });
        }
    }
    Ok(FactPage {
        facts: items.into_iter().map(|(_, f)| f).collect(),
        next,
    })
}

/// The ONE paging rule behind [`page_keys`] and [`page_facts`]: the items
/// strictly after `after`, sorted by key (first kept per key), cut where the
/// summed `cost` would exceed `budget_bytes` (but never empty while items
/// remain), with the next cursor when more remain.
fn page_by_key<T>(
    items: Vec<(u64, T)>,
    after: Option<u64>,
    budget_bytes: usize,
    cost: impl Fn(u64, &T) -> usize,
) -> (Vec<(u64, T)>, Option<u64>) {
    let mut sorted: Vec<(u64, T)> = items
        .into_iter()
        .filter(|(k, _)| after.is_none_or(|a| *k > a))
        .collect();
    sorted.sort_by_key(|(k, _)| *k);
    sorted.dedup_by_key(|(k, _)| *k);
    let mut used = 2usize; // `[` and `]`
    let mut take = 0usize;
    for (key, item) in &sorted {
        let c = cost(*key, item);
        if take > 0 && used.saturating_add(c) > budget_bytes {
            break;
        }
        used = used.saturating_add(c);
        take += 1;
    }
    let more = take < sorted.len();
    sorted.truncate(take);
    let next = if more {
        sorted.last().map(|(k, _)| *k)
    } else {
        None
    };
    (sorted, next)
}

/// Why a paged collection from one owner failed. Every variant fails the whole
/// collection: the gateway never reports a partial key set.
#[derive(Debug)]
pub enum PagedCollectError<E> {
    /// Fetching a page failed (transport error, non-200, malformed body).
    Fetch(E),
    /// A page broke the cursor contract (a key or cursor not strictly after
    /// the previous cursor, or a `next` that is not the page's last key), so
    /// the walk could repeat or skip keys.
    Protocol(String),
}

/// The gateway side: walks an owner's pages from the first, calling `fetch`
/// with each cursor, and returns the union of every page's keys — only once
/// the last page (no `next`) arrived. Any failed fetch or cursor violation
/// fails the walk. Every request carries `receive_limit_bytes` (the gateway's
/// own WebSocket receive limit) so the owner never sends a page larger than
/// the gateway accepts.
pub async fn collect_paged<E, F, Fut>(
    receive_limit_bytes: usize,
    mut fetch: F,
) -> Result<Vec<u64>, PagedCollectError<E>>
where
    F: FnMut(CollectionPageRequest) -> Fut,
    Fut: Future<Output = Result<CollectionPage, E>>,
{
    let items = walk_pages(receive_limit_bytes, |req| {
        let fut = fetch(req);
        async move {
            let page = fut.await?;
            Ok((page.keys.into_iter().map(|k| (k, ())).collect(), page.next))
        }
    })
    .await?;
    Ok(items.into_iter().map(|(k, ())| k).collect())
}

/// [`collect_paged`] for a fact collection (#3411): the union of every
/// [`FactPage`]'s facts, under the same cursor contract and fail-closed walk.
pub async fn collect_paged_facts<E, F, Fut>(
    receive_limit_bytes: usize,
    mut fetch: F,
) -> Result<Vec<KeyedFact>, PagedCollectError<E>>
where
    F: FnMut(CollectionPageRequest) -> Fut,
    Fut: Future<Output = Result<FactPage, E>>,
{
    let items = walk_pages(receive_limit_bytes, |req| {
        let fut = fetch(req);
        async move {
            let page = fut.await?;
            Ok((
                page.facts.into_iter().map(|f| (f.key, f)).collect(),
                page.next,
            ))
        }
    })
    .await?;
    Ok(items.into_iter().map(|(_, f)| f).collect())
}

/// The ONE page walk behind [`collect_paged`] and [`collect_paged_facts`]:
/// each page is its keyed items and its `next` cursor.
async fn walk_pages<T, E, F, Fut>(
    receive_limit_bytes: usize,
    mut fetch: F,
) -> Result<Vec<(u64, T)>, PagedCollectError<E>>
where
    F: FnMut(CollectionPageRequest) -> Fut,
    Fut: Future<Output = Result<(Vec<(u64, T)>, Option<u64>), E>>,
{
    let mut all = Vec::new();
    let mut after: Option<u64> = None;
    loop {
        let (items, next) = fetch(CollectionPageRequest {
            after,
            max_bytes: Some(u64::try_from(receive_limit_bytes).unwrap_or(u64::MAX)),
        })
        .await
        .map_err(PagedCollectError::Fetch)?;
        if let Some(a) = after
            && items.iter().any(|(k, _)| *k <= a)
        {
            return Err(PagedCollectError::Protocol(format!(
                "page after {a} returned a key not after the cursor"
            )));
        }
        match next {
            None => {
                all.extend(items);
                return Ok(all);
            }
            Some(next) => {
                if items.last().map(|(k, _)| *k) != Some(next) {
                    return Err(PagedCollectError::Protocol(format!(
                        "page cursor {next} is not the page's last key"
                    )));
                }
                all.extend(items);
                after = Some(next);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block_on<F: Future>(fut: F) -> F::Output {
        // The fetches below are ready futures, so one poll completes the walk.
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut fut = std::pin::pin!(fut);
        loop {
            if let std::task::Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
                return out;
            }
        }
    }

    #[test]
    fn key_json_bytes_matches_serde() {
        for key in [0u64, 9, 10, 99, 100, 12345, u64::MAX] {
            assert_eq!(
                key_json_bytes(key),
                serde_json::to_string(&key).unwrap().len() + 1
            );
        }
        assert_eq!(key_json_bytes(u64::MAX), MAX_KEY_JSON_BYTES);
    }

    /// Every page's JSON fits the budget, and the walk returns every key
    /// exactly once, for budgets from the minimum upward.
    #[test]
    fn pages_fit_the_budget_and_cover_every_key() {
        let keys: Vec<u64> = (0..500u64).map(|i| i * 7919 + i * i).rev().collect();
        let mut expected = keys.clone();
        expected.sort_unstable();
        for budget in [MAX_KEY_JSON_BYTES, 40, 100, 1000, 1 << 20] {
            let mut pages = 0usize;
            let got = block_on(collect_paged(usize::MAX, |req: CollectionPageRequest| {
                pages += 1;
                let page = page_keys(keys.iter().copied(), req.after, budget);
                let body = serde_json::to_string(&page.keys).unwrap();
                assert!(
                    body.len() <= budget.max(MAX_KEY_JSON_BYTES + 2),
                    "page of {} bytes over budget {budget}",
                    body.len()
                );
                std::future::ready(Ok::<_, ()>(page))
            }))
            .unwrap();
            assert_eq!(got, expected, "budget {budget}");
            if budget == 1 << 20 {
                assert_eq!(pages, 1);
            } else {
                assert!(pages > 1, "budget {budget} paged");
            }
        }
    }

    #[test]
    fn empty_listing_is_one_empty_page() {
        let page = page_keys(std::iter::empty(), None, 100);
        assert_eq!(page, CollectionPage::default());
        assert_eq!(
            serde_json::to_value(&page).unwrap(),
            serde_json::json!({"keys": []})
        );
    }

    /// A failure on any page fails the whole walk: never a partial key set.
    #[test]
    fn a_failed_page_fails_the_collection() {
        let keys: Vec<u64> = (1..=100).collect();
        let mut calls = 0;
        let res = block_on(collect_paged(usize::MAX, |req: CollectionPageRequest| {
            calls += 1;
            let out = if calls == 3 {
                Err("peer answered 503")
            } else {
                Ok(page_keys(keys.iter().copied(), req.after, 60))
            };
            std::future::ready(out)
        }));
        assert!(matches!(
            res,
            Err(PagedCollectError::Fetch("peer answered 503"))
        ));
    }

    /// A page that breaks the cursor contract (repeats keys, or a cursor that
    /// is not its last key) fails closed instead of looping or skipping.
    #[test]
    fn a_cursor_violation_fails_closed() {
        let res = block_on(collect_paged(usize::MAX, |_req: CollectionPageRequest| {
            std::future::ready(Ok::<_, ()>(CollectionPage {
                keys: vec![1, 2],
                next: Some(2),
            }))
        }));
        assert!(matches!(res, Err(PagedCollectError::Protocol(_))));
        let res = block_on(collect_paged(usize::MAX, |_req: CollectionPageRequest| {
            std::future::ready(Ok::<_, ()>(CollectionPage {
                keys: vec![1, 2],
                next: Some(5),
            }))
        }));
        assert!(matches!(res, Err(PagedCollectError::Protocol(_))));
    }

    #[test]
    fn budget_tracks_the_ws_limit() {
        assert_eq!(collection_page_budget(0), MAX_KEY_JSON_BYTES);
        assert_eq!(collection_page_budget(1024 + 2000), 1000);
        assert_eq!(
            serde_json::to_value(CollectionPageRequest {
                after: Some(3),
                max_bytes: None
            })
            .unwrap(),
            serde_json::json!({"after": 3})
        );
    }

    /// The owner sizes a page to the SMALLER of its own and the gateway's
    /// receive limit (both directions), and an older gateway (no `maxBytes`)
    /// gets the owner's own budget.
    #[test]
    fn request_budget_is_clamped_to_both_ends() {
        let small = 1024 + 2000;
        let big = 1024 + 2_000_000;
        let req = |max_bytes| CollectionPageRequest {
            after: None,
            max_bytes,
        };
        assert_eq!(request_page_budget(big, &req(Some(small as u64))), 1000);
        assert_eq!(request_page_budget(small, &req(Some(big as u64))), 1000);
        assert_eq!(request_page_budget(small, &req(None)), 1000);
        assert_eq!(request_page_budget(small, &req(Some(u64::MAX))), 1000);
    }

    /// The gateway stamps its receive limit on every page request.
    #[test]
    fn the_walk_advertises_the_gateway_receive_limit() {
        let mut seen = Vec::new();
        let keys: Vec<u64> = (1..=50).collect();
        block_on(collect_paged(4096, |req: CollectionPageRequest| {
            seen.push(req.max_bytes);
            std::future::ready(Ok::<_, ()>(page_keys(keys.iter().copied(), req.after, 40)))
        }))
        .unwrap();
        assert!(seen.len() > 1);
        assert!(seen.iter().all(|m| *m == Some(4096)));
    }

    fn fact(key: u64) -> KeyedFact {
        KeyedFact {
            key,
            fact: serde_json::json!({"key": key, "pad": "x".repeat((key % 7) as usize * 10)}),
        }
    }

    /// #3411: every fact page's JSON fits the budget, and the walk returns
    /// every fact exactly once (first per key), ascending, for budgets from
    /// one fact upward.
    #[test]
    fn fact_pages_fit_the_budget_and_cover_every_fact() {
        let mut facts: Vec<KeyedFact> = (0..300u64).rev().map(fact).collect();
        facts.push(KeyedFact {
            key: 5,
            fact: serde_json::json!("duplicate"),
        });
        let expected: Vec<KeyedFact> = (0..300u64).map(fact).collect();
        let max_fact = expected
            .iter()
            .map(|f| serde_json::to_vec(f).unwrap().len() + 2)
            .max()
            .unwrap();
        for budget in [max_fact, 200, 1000, 1 << 20] {
            let mut pages = 0usize;
            let got = block_on(collect_paged_facts(usize::MAX, |req| {
                pages += 1;
                let page = page_facts(facts.clone(), req.after, budget).unwrap();
                let body = serde_json::to_string(&page.facts).unwrap();
                assert!(
                    body.len() <= budget,
                    "page of {} bytes over budget {budget}",
                    body.len()
                );
                std::future::ready(Ok::<_, ()>(page))
            }))
            .unwrap();
            assert_eq!(got, expected, "budget {budget}");
            assert_eq!(pages > 1, budget != 1 << 20, "budget {budget}");
        }
    }

    /// A fact page that breaks the cursor contract, or a failed page, fails
    /// the whole fact collection.
    #[test]
    fn fact_walk_fails_closed() {
        let res = block_on(collect_paged_facts(usize::MAX, |_req| {
            std::future::ready(Ok::<_, ()>(FactPage {
                facts: vec![fact(1), fact(2)],
                next: Some(2),
            }))
        }));
        assert!(matches!(res, Err(PagedCollectError::Protocol(_))));
        let res = block_on(collect_paged_facts(usize::MAX, |_req| {
            std::future::ready(Err::<FactPage, _>("503"))
        }));
        assert!(matches!(res, Err(PagedCollectError::Fetch("503"))));
        assert_eq!(
            serde_json::to_value(page_facts(Vec::new(), None, 100).unwrap()).unwrap(),
            serde_json::json!({"facts": []})
        );
    }

    /// #3411 review: a single fact larger than the page budget (e.g. one
    /// with thousands of incident keys) fails the page instead of producing
    /// a frame over the peer message limit — whether it is the first fact,
    /// or reached after the cursor.
    #[test]
    fn oversized_single_fact_fails_the_page() {
        let big = KeyedFact {
            key: 7,
            fact: serde_json::json!({"activeIncidentKeys": (0..5000u64).collect::<Vec<_>>()}),
        };
        let budget = 1000;
        let err = page_facts(vec![big.clone()], None, budget).unwrap_err();
        assert_eq!((err.key, err.budget_bytes), (7, budget));
        assert!(err.bytes > budget);
        let err = page_facts(vec![fact(1), big.clone(), fact(9)], Some(1), budget).unwrap_err();
        assert_eq!(err.key, 7);
        // A fact exactly at the budget still fits.
        let exact = serde_json::to_vec(&vec![fact(3)]).unwrap().len();
        assert!(page_facts(vec![fact(3)], None, exact).is_ok());
        assert!(page_facts(vec![fact(3)], None, exact - 1).is_err());
    }
}
