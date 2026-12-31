//! Isolates a spawned server from the configuration in the test runner's own
//! environment.

use std::process::Command;

/// True for an inherited variable the server reads as configuration: every
/// `NANOBPM_*` / `NANOBPMN_*` knob (e.g. `NANOBPMN_DATA_DIR`, which outranks
/// `NANOBPMN_JOURNAL`; `NANOBPMN_READ_DB`; `NANOBPM_MCP_ENABLED`) plus `PORT`.
/// In any case, as Windows looks variables up: a server there also reads
/// `Nanobpmn_Raft_Election_Min_Ms`. Elsewhere it ignores such a name.
pub fn is_server_config_var(name: &str) -> bool {
    let name = name.to_ascii_uppercase();
    name.starts_with("NANOBPM") || name == "PORT"
}

/// Remove every inherited server-config variable so a test node is isolated
/// to its scratch dir and the test's explicit env, never the runner's.
pub fn scrub_inherited_server_env(command: &mut Command) {
    for (name, _) in std::env::vars_os() {
        if name.to_str().is_some_and(is_server_config_var) {
            command.env_remove(&name);
        }
    }
}
