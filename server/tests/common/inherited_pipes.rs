//! Pre-`main` sanitiser that closes inherited pipe descriptors in a test binary
//! (#1779, #2618).
//!
//! Included by every `tests/*.rs` harness (through `tests/common/mod.rs`) AND by
//! the server's own unit-test binary (`src/main.rs`, `#[cfg(test)]` via
//! `#[path]`), so both test-binary kinds share this one implementation. The
//! server unit-test binary hosts the long `clustered_startup_tests`; without the
//! sanitiser one of them could inherit a sibling test's stdout during nextest's
//! racy `pipe()`→`FD_CLOEXEC` window on macOS and keep it open past exit
//! (`LEAK-FAIL` of e.g. `rest_job_statistics_is_incomplete_after_eviction`).

/// Closes every pipe this test process **inherited** beyond stdin/stdout/stderr
/// (#1779). Runs before `main` (see [`CLOSE_INHERITED_PIPES`]), when no test code
/// has opened anything yet, so every pipe found at fd >= 3 is a stray.
///
/// Root cause it removes: on macOS the test runner (nextest) creates each test's
/// stdout/stderr pipe with `pipe()` and only then sets `FD_CLOEXEC`, so a
/// sibling test process spawned in that window inherits the pipe's write end.
/// Any long-lived test process (an e2e harness and the server it spawns, or a
/// slow test in the server's unit-test binary, #2618) then held it, so the stray kept the *other* test's stdout open long after that
/// test exited, and nextest failed it with `LEAK-FAIL` under parallel load. The
/// harness cannot fix the runner, but it can refuse to hold handles it never
/// asked for. Only FIFOs are closed: that is the leaking class, and leaving
/// other inherited descriptors alone keeps the sanitiser narrow.
#[cfg(unix)]
extern "C" fn close_inherited_pipes() {
    // SAFETY: plain descriptor-table syscalls on fds we do not otherwise use;
    // nothing in this process has opened a descriptor yet (pre-main).
    unsafe {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        let max_fd = if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) == 0 {
            limit.rlim_cur.min(65_536) as libc::c_int
        } else {
            1_024
        };
        for fd in 3..max_fd {
            let mut stat: libc::stat = std::mem::zeroed();
            if libc::fstat(fd, &mut stat) == 0 && (stat.st_mode & libc::S_IFMT) == libc::S_IFIFO {
                libc::close(fd);
            }
        }
    }
}

/// Registers [`close_inherited_pipes`] as a pre-`main` initializer of every e2e
/// test binary that includes this module.
#[cfg(target_vendor = "apple")]
#[used]
#[unsafe(link_section = "__DATA,__mod_init_func")]
static CLOSE_INHERITED_PIPES: extern "C" fn() = close_inherited_pipes;

/// Registers [`close_inherited_pipes`] as a pre-`main` initializer of every e2e
/// test binary that includes this module.
#[cfg(all(unix, not(target_vendor = "apple")))]
#[used]
#[unsafe(link_section = ".init_array")]
static CLOSE_INHERITED_PIPES: extern "C" fn() = close_inherited_pipes;

/// #1779 / #2618 guard: a test process must not keep a pipe it merely
/// INHERITED. Lives here so EVERY test binary including this module (each e2e
/// harness and the server's unit-test binary) proves its own sanitiser runs.
///
/// Reproduces the racy runner window deterministically: re-exec this test
/// binary with a non-`CLOEXEC` pipe fd, and require the child to find it closed.
#[cfg(unix)]
#[test]
fn inherited_pipe_fds_are_closed_before_tests_run() {
    const CHILD_ENV: &str = "NANOBPMN_TEST_INHERITED_PIPE_FD";
    if let Ok(fd) = std::env::var(CHILD_ENV) {
        let fd: i32 = fd.parse().expect("fd number");
        // SAFETY: F_GETFD only queries the descriptor table.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        assert_eq!(
            flags, -1,
            "inherited pipe fd {fd} is still open in the test process"
        );
        return;
    }

    // libtest names a test by its module path without the crate segment.
    let module = module_path!().split_once("::").map_or("", |(_, rest)| rest);
    let name = format!("{module}::inherited_pipe_fds_are_closed_before_tests_run");

    let mut fds = [0i32; 2];
    // SAFETY: `fds` is a valid two-element buffer; plain `pipe()` leaves both
    // ends without FD_CLOEXEC, exactly like the racy runner window.
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0, "pipe()");
    let output = std::process::Command::new(std::env::current_exe().expect("test binary path"))
        .args([name.as_str(), "--exact", "--test-threads=1"])
        .env(CHILD_ENV, fds[1].to_string())
        .stdin(std::process::Stdio::null())
        .output()
        .expect("spawn child test process");
    // SAFETY: closing the two descriptors this test created.
    unsafe {
        libc::close(fds[0]);
        libc::close(fds[1]);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("1 passed"),
        "the child must run exactly this guard ({name}); stdout: {stdout}"
    );
    assert!(
        output.status.success(),
        "child kept the inherited pipe open: {stdout}"
    );
}
