//! The drain, and the history comparison it depends on.

use nano_server_net::cluster_tls::{AutoTls, upgrade_plaintext_url};
use nano_server_net::secret::CLUSTER_SECRET_HEADER;

use super::harness::*;

/// Asks the source for a new history comparison, as another go-live would.
fn begin_comparison(pair: &Pair) -> Result<(u16, String), reqwest::Error> {
    let attached = std::fs::read(pair.standby_dir().join("standby-attached.json")).unwrap();
    let attached: serde_json::Value = serde_json::from_slice(&attached).unwrap();
    let body = serde_json::json!({"step": "begin", "journal": attached["journal_id"]}).to_string();
    let url = format!(
        "http://127.0.0.1:{}/standby/v1/handover/history",
        pair.internal
    );
    let tls = AutoTls::from_secret(SECRET.as_bytes(), "test").unwrap();
    let tls = tls.client_config(nano_tls::mode()).unwrap();
    let client = nano_tls::reqwest_client_builder().use_preconfigured_tls((*tls).clone());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let answer = client
            .timeout(BUDGET)
            .build()?
            .post(upgrade_plaintext_url(&url).unwrap())
            .header(CLUSTER_SECRET_HEADER, SECRET)
            .body(body)
            .send()
            .await?;
        Ok((answer.status().as_u16(), answer.text().await?))
    })
}

/// A new comparison takes over the retention hold, so it ends the go-live that
/// is drained rather than leave it paused with totals that no longer count.
#[test]
fn a_new_comparison_ends_an_unfinished_drain() {
    let pair = Pair::new("superseded");
    let source = pair.source(&[]);
    create_n(source.port, 1);
    pair.attach();
    // The source stays paused: its standby dies before it asks for the fence.
    let (code, _, err) = pair.go_live(&[(CRASH, "standby-applied")]);
    assert_eq!(code, -1, "killed, {err}");
    assert!(create(source.port).is_none(), "the source is paused");

    let (status, raw) = begin_comparison(&pair).unwrap();
    assert_eq!(status, 200, "{raw}");
    assert!(create(source.port).is_some(), "the source is still paused");

    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("was aborted"), "{err}");
    assert_eq!(pair.leaders(), (true, false));
}

/// Work that blocks the standby for longer than the source keeps a comparison
/// nobody asks about, such as a refreshed checkpoint of large data, does not
/// end the comparison.
#[test]
fn a_round_longer_than_the_comparison_lease_does_not_end_it() {
    let pair = Pair::new("long-round");
    let mut source = pair.source(&[(CRASH, "source-short-lease")]);
    create_n(source.port, 1);
    pair.attach();
    let (code, _, err) = pair.go_live(&[(CRASH, "standby-round-stalls")]);
    assert!(err.contains("the round stalls"), "{err}");
    assert_eq!(code, 0, "{err}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(pair.leaders(), (false, true));
}

/// Once the source has compared the histories, no new comparison can take the
/// retention hold away before the fence is durable.
#[test]
fn no_comparison_begins_while_the_source_fences_itself() {
    let pair = Pair::new("fencing");
    let mut source = pair.source(&[(CRASH, "source-fence-stalls")]);
    create_n(source.port, 1);
    pair.attach();
    std::thread::scope(|s| {
        let go_live = s.spawn(|| pair.go_live(&[]));
        until("the histories are compared", || {
            source.stderr.lock().unwrap().contains("the fence stalls")
        });
        // Refused, or cut off by the restart of the fenced source.
        let begun = begin_comparison(&pair);
        assert!(!matches!(begun, Ok((200, _))), "{begun:?}");
        let (code, _, err) = go_live.join().unwrap();
        assert_eq!(code, 0, "{err}");
    });
    source.restarted();
    is_fenced(source.port);
    assert_eq!(pair.leaders(), (false, true));
}

/// A journal writer that never acknowledges the drain's barrier does not keep
/// the source paused past the drain timeout.
#[test]
fn a_stalled_journal_does_not_outlast_the_drain_timeout() {
    let pair = Pair::new("stalled");
    let source = pair.source(&[(CRASH, "source-journal-stalls"), (DRAIN_TIMEOUT, "1000")]);
    create_n(source.port, 1);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 1, "{err}");
    until("the source serves again", || create(source.port).is_some());
    assert_eq!(pair.leaders(), (true, false));
}

/// A drain longer than the default 30 s, within the budget both sides are
/// given: the standby waits for its answer as long as the source may take.
#[test]
fn a_slow_drain_within_its_budget_goes_live() {
    let pair = Pair::under_load("slow-drain", None);
    let mut source = pair.source(&[(CRASH, "source-journal-slow")]);
    create_n(source.port, 1);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    assert_eq!(pair.leaders(), (false, true));
}
