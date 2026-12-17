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
    let mut sorted: Vec<u64> = keys
        .into_iter()
        .filter(|k| after.is_none_or(|a| *k > a))
        .collect();
    sorted.sort_unstable();
    sorted.dedup();
    let mut used = 2usize; // `[` and `]`
    let mut take = 0usize;
    for key in &sorted {
        let cost = key_json_bytes(*key);
        if take > 0 && used.saturating_add(cost) > budget_bytes {
            break;
        }
        used = used.saturating_add(cost);
        take += 1;
    }
    let more = take < sorted.len();
    sorted.truncate(take);
    let next = if more { sorted.last().copied() } else { None };
    CollectionPage { keys: sorted, next }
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
/// fails the walk.
pub async fn collect_paged<E, F, Fut>(mut fetch: F) -> Result<Vec<u64>, PagedCollectError<E>>
where
    F: FnMut(CollectionPageRequest) -> Fut,
    Fut: Future<Output = Result<CollectionPage, E>>,
{
    let mut all = Vec::new();
    let mut after: Option<u64> = None;
    loop {
        let page = fetch(CollectionPageRequest { after })
            .await
            .map_err(PagedCollectError::Fetch)?;
        if let Some(a) = after
            && page.keys.iter().any(|k| *k <= a)
        {
            return Err(PagedCollectError::Protocol(format!(
                "page after {a} returned a key not after the cursor"
            )));
        }
        match page.next {
            None => {
                all.extend(page.keys);
                return Ok(all);
            }
            Some(next) => {
                if page.keys.last() != Some(&next) {
                    return Err(PagedCollectError::Protocol(format!(
                        "page cursor {next} is not the page's last key"
                    )));
                }
                all.extend(page.keys);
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
            let got = block_on(collect_paged(|req: CollectionPageRequest| {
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
        let res = block_on(collect_paged(|req: CollectionPageRequest| {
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
        let res = block_on(collect_paged(|_req: CollectionPageRequest| {
            std::future::ready(Ok::<_, ()>(CollectionPage {
                keys: vec![1, 2],
                next: Some(2),
            }))
        }));
        assert!(matches!(res, Err(PagedCollectError::Protocol(_))));
        let res = block_on(collect_paged(|_req: CollectionPageRequest| {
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
            serde_json::to_value(CollectionPageRequest { after: Some(3) }).unwrap(),
            serde_json::json!({"after": 3})
        );
    }
}
