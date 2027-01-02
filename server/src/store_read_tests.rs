use std::{
    path::Path,
    sync::{Arc, mpsc},
    time::Duration,
};

use nanobpmn_read_model::ReadStore;
use tokio::sync::Semaphore;

use crate::await_completion::{Wanted, root_scope_variables};

/// Runs `f` while another thread holds the only connection of `store`, as a
/// projection does.
pub(crate) async fn while_held<T>(store: &Arc<ReadStore>, f: impl Future<Output = T>) -> T {
    let (held, is_held) = tokio::sync::oneshot::channel();
    let (release, released) = mpsc::channel::<()>();
    let holder = std::thread::spawn({
        let store = Arc::clone(store);
        move || {
            store
                .with_read_conn(|_| {
                    held.send(()).expect("the test waits");
                    let _ = released.recv();
                    Ok(())
                })
                .expect("reads");
        }
    });
    is_held.await.expect("held");
    let out = f.await;
    drop(release);
    holder.join().expect("released");
    out
}

/// The defect of #4791: a deadline fires while the store is held, even on a
/// runtime with one thread, and the abandoned read keeps its permit until it
/// really ends.
#[tokio::test]
async fn a_deadline_fires_while_the_store_is_held() {
    static PERMITS: Semaphore = Semaphore::const_new(1);
    let store = Arc::new(ReadStore::open(None).expect("opens"));
    let lookup = || {
        let store = Arc::clone(&store);
        crate::search::admitted_blocking(&PERMITS, "a read permit", move || {
            store.try_process_instance(1).map(|row| row.is_none())
        })
    };
    while_held(&store, async {
        let late = super::within(Duration::from_millis(50), lookup()).await;
        assert!(late.is_err(), "the store was held");
        assert_eq!(PERMITS.available_permits(), 0, "the read still runs");
    })
    .await;
    // Admitted only once the abandoned read has ended.
    assert!(matches!(lookup().await, Ok(Ok(true))));
}

/// The runtime guard: a read made directly under a deadline panics in debug
/// builds, also while nothing holds the store.
#[tokio::test]
async fn a_direct_store_read_under_a_deadline_is_refused() {
    let store = Arc::new(ReadStore::open(None).expect("opens"));
    assert!(store.process_instance(1).is_none());
    let direct = tokio::spawn({
        let store = Arc::clone(&store);
        async move {
            super::within(Duration::from_secs(60), async {
                tokio::task::yield_now().await;
                store.process_instance(1).is_none()
            })
            .await
        }
    });
    let refused = direct.await.is_err_and(|e| e.is_panic());
    assert_eq!(refused, cfg!(debug_assertions), "only debug builds refuse");
    let moved = super::within(Duration::from_secs(60), {
        let store = Arc::clone(&store);
        super::read(move || store.process_instance(1).is_none())
    });
    assert_eq!(moved.await, Ok(Ok(true)));
}

/// The wait for a completion makes no store read of its own task, neither for
/// the state nor, once the instance completed, for its variables: the request's
/// deadline covers both. The outer deadline makes the runtime guard see a read
/// that was left outside the inner one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_awaited_completion_reads_its_variables_under_the_deadline() {
    let server = crate::build_server_in_memory(
        vec![crate::Journal::in_memory_partition(0)],
        crate::cluster::Topology::single(1),
    );
    server
        .deploy_centralized(
            vec![(
                "straight.bpmn".into(),
                crate::subscription_placement_tests::STRAIGHT_THROUGH_BPMN.into(),
            )],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let vars = ["x", "y"]
        .map(|name| (name.to_string(), nanobpmn_engine_core::Value::Int(7)))
        .into();
    let (key, _) = server
        .create_for_stream(Some("straight-through".into()), None, vars)
        .await
        .expect("create");
    let names = vec!["x".to_string()];
    let wait =
        server.await_completion_for_stream(key, Some(&names), Some(20_000), Default::default());
    let (variables, completed) = super::within(Duration::from_secs(60), wait)
        .await
        .expect("ends");
    assert!(completed);
    assert_eq!(variables.len(), 1);
    assert_eq!(variables.get("x").map(|x| &x.0), Some(&7.into()));
    // The read itself leaves the others out, so they are never decoded.
    let read = |names: &[&str]| {
        let wanted = Wanted(names.iter().map(ToString::to_string).collect());
        let vars = root_scope_variables(&server.store, key, &wanted);
        vars.keys().cloned().collect::<Vec<_>>()
    };
    assert_eq!(read(&["x"]), ["x"]);
    assert_eq!(read(&[]), ["x", "y"]);
}

/// Lines of production code in `src` that set a Tokio timeout directly.
fn raw_timeouts(src: &str) -> Vec<usize> {
    let tests: Vec<_> = crate::inline_test_module_guard::inline_test_modules(src)
        .iter()
        .map(|m| m.line..m.line + m.len)
        .collect();
    src.lines()
        .enumerate()
        .map(|(i, line)| (i + 1, line.trim_start()))
        .filter(|(n, line)| {
            !line.starts_with("//")
                && !tests.iter().any(|t| t.contains(n))
                && (line.contains("time::timeout(")
                    || line.contains("time::timeout_at(")
                    || (line.starts_with("use tokio::time") && line.contains("timeout")))
        })
        .map(|(n, _)| n)
        .collect()
}

fn scan(dir: &Path, found: &mut Vec<String>, files: &mut usize) {
    for entry in std::fs::read_dir(dir).expect("lists") {
        let path = entry.expect("entry").path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if path.is_dir() {
            // `bin/nano-exporter` has no read store.
            if name != "bin" && !name.ends_with("tests") {
                scan(&path, found, files);
            }
        } else if name.ends_with(".rs") && !name.ends_with("tests.rs") && name != "store_read.rs" {
            *files += 1;
            let src = std::fs::read_to_string(&path).expect("reads");
            for line in raw_timeouts(&src) {
                found.push(format!("{}:{line}", path.display()));
            }
        }
    }
}

/// The source guard: a raw timeout would hide a store read from the runtime
/// guard.
#[test]
fn production_deadlines_go_through_store_read() {
    let (mut found, mut files) = (Vec::new(), 0);
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    scan(&src, &mut found, &mut files);
    assert!(files > 50, "the scan saw only {files} files");
    assert!(
        found.is_empty(),
        "use `store_read::within` / `within_at` instead of a raw Tokio timeout, and \
         `store_read::read` for a store read under it (#4791): {found:#?}"
    );
}

#[test]
fn the_source_guard_sees_production_code_only() {
    let src = "\
// tokio::time::timeout(a, b)
fn f() {
    tokio::time::timeout(a, b);
    tokio::time::timeout_at(a, b);
}
#[cfg(test)]
mod tests {
    fn g() {
        tokio::time::timeout(a, b);
    }
}
";
    assert_eq!(raw_timeouts(src), [3, 4]);
    assert_eq!(raw_timeouts("use tokio::time::{sleep, timeout};\n"), [1]);
}
