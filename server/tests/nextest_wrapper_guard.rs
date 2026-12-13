//! Guard (issue #2641): on macOS every test binary runs through
//! `.config/close-inherited-pipes.sh`, which closes FIFOs inherited from
//! nextest's racy `pipe()`→`FD_CLOEXEC` window BEFORE exec-ing the (slow to
//! start) test binary. The pre-main sanitiser alone left a 0.25-3 s window on a
//! freshly linked binary, longer than the 500 ms leak-timeout (LEAK-FAIL).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::{Path, PathBuf};

fn config_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(".config")
}

/// The default profile must wire the wrapper for every macOS test.
#[test]
fn default_profile_wraps_every_macos_test_in_the_pipe_closer() {
    let text = std::fs::read_to_string(config_dir().join("nextest.toml")).unwrap();
    let compact: String = text.split_whitespace().collect();
    assert!(
        compact.contains("experimental=[\"wrapper-scripts\"]"),
        "nextest.toml must enable the wrapper-scripts feature"
    );
    assert!(
        compact.contains(
            "[scripts.wrapper.close-inherited-pipes]command={command-line=\".config/close-inherited-pipes.sh\",relative-to=\"workspace-root\"}"
        ),
        "nextest.toml must define the close-inherited-pipes wrapper"
    );
    assert!(
        compact.contains(
            "[[profile.default.scripts]]platform='cfg(target_os=\"macos\")'filter='all()'run-wrapper='close-inherited-pipes'"
        ),
        "the default profile must run every macOS test through the wrapper"
    );
}

/// The wrapper itself must close an inherited (non-CLOEXEC) pipe before it
/// execs the test command, and must pass the command's exit status through.
// The wrapper is wired solely for macOS, where /bin/sh is bash. Run it under
// bash explicitly (dash rejects `exec N>&-` for N > 9) so the probe means the
// same on every Unix host — and the code stays under the Linux clippy gate.
#[cfg(unix)]
#[test]
fn wrapper_closes_inherited_pipes_before_exec() {
    let script = config_dir().join("close-inherited-pipes.sh");
    let mut fds = [0i32; 2];
    // SAFETY: valid two-element buffer; plain `pipe()` leaves both ends
    // inheritable, exactly like the runner's racy window.
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0, "pipe()");
    let check = |probe: &str| {
        std::process::Command::new("bash")
            .arg(&script)
            .args(["/bin/sh", "-c", probe])
            .stdin(std::process::Stdio::null())
            .status()
            .expect("run wrapper")
    };
    // The exec'd command sees neither end of the inherited pipe.
    let closed = check(&format!(
        "[ ! -e /dev/fd/{} ] && [ ! -e /dev/fd/{} ]",
        fds[0], fds[1]
    ));
    // Exit status passes through, so a failing test still fails.
    let failing = check("exit 7");
    // SAFETY: closing the two descriptors this test created.
    unsafe {
        libc::close(fds[0]);
        libc::close(fds[1]);
    }
    assert!(closed.success(), "wrapper left an inherited pipe open");
    assert_eq!(
        failing.code(),
        Some(7),
        "wrapper must pass the exit status through"
    );
}
