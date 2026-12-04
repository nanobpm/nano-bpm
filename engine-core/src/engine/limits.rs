//! Engine input limits: business-id, error-message and job-type bounds.

use super::EngineError;

/// The spec's `BusinessId` maximum length (`spec/identifiers.yaml`,
/// `maxLength: 256`), counted in characters as JSON Schema does.
pub const BUSINESS_ID_MAX_CHARS: usize = 256;

/// Longest job error message (in characters) the engine records, matching
/// Zeebe's `EngineConfiguration.DEFAULT_MAX_ERROR_MESSAGE_SIZE` (#1327).
pub const MAX_ERROR_MESSAGE_LEN: usize = 10_000;

/// Longest evaluated job type the engine accepts: Zeebe's default
/// `maxWorkerTypeLength` (`EngineConfiguration.DEFAULT_MAX_WORKER_TYPE_LENGTH =
/// 32 * 1024`), enforced by `BpmnJobBehavior.evalTypeExp`. A `taskDefinition`
/// `type` expression whose resolved value exceeds this raises an
/// `EXTRACT_VALUE_ERROR` incident instead of creating the job (#1390). The single
/// source of truth — [`super::expression`] re-uses it.
pub const MAX_JOB_TYPE_LENGTH: usize = 32 * 1024;

/// Largest multi-instance input collection the engine expands (#2301). Zeebe
/// has no named cardinality setting: its bound is the record batch size
/// (`maxMessageSize`, 4 MB by default), which a body activation carrying a
/// larger collection exceeds, failing the activation. A fixed element count is
/// our deterministic equivalent — a per-host setting could differ across
/// replicas of one partition — and, like an unreadable collection, an
/// over-large one raises an `EXTRACT_VALUE_ERROR` incident on the body instead
/// of spawning an unbounded number of children.
pub const MAX_MULTI_INSTANCE_CARDINALITY: usize = 100_000;

/// Limits a worker-reported job error message like Zeebe's
/// `StringUtil.limitString(msg, DEFAULT_MAX_ERROR_MESSAGE_SIZE)`: a message
/// longer than [`MAX_ERROR_MESSAGE_LEN`] **UTF-16 code units** (Java
/// `String.length()`) keeps its first that-many units followed by `"..."`. Unlike
/// Java's `substring`, it never splits a surrogate pair: an astral character
/// that would straddle the bound is dropped whole.
pub fn limit_error_message(message: String) -> String {
    let mut units = 0usize;
    for (idx, ch) in message.char_indices() {
        units += ch.len_utf16();
        if units > MAX_ERROR_MESSAGE_LEN {
            let mut limited = message;
            limited.truncate(idx);
            limited.push_str("...");
            return limited;
        }
    }
    message
}

/// The single business-id range check (1..=[`BUSINESS_ID_MAX_CHARS`]
/// characters) applied to every command that carries one. `None` is valid.
/// Public so a host fanning one command out to several partitions can reject
/// up front (atomically) with the engine's own rule.
pub fn check_business_id(business_id: Option<&str>) -> Result<(), EngineError> {
    let Some(id) = business_id else {
        return Ok(());
    };
    let chars = id.chars().count();
    if (1..=BUSINESS_ID_MAX_CHARS).contains(&chars) {
        Ok(())
    } else {
        Err(EngineError::BusinessIdInvalid { chars })
    }
}
