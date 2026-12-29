//! Deploy validation of `zeebe:jobPriorityDefinition` (#4663), as Camunda's
//! `ZeebeJobPriorityDefinitionValidator` and its single-definition rule: the
//! value is a 32-bit integer literal or a FEEL expression, and the process and
//! each job-based element declare at most one.

use super::{ParseError, ValidationInput};

pub(crate) fn validate(input: &ValidationInput<'_>) -> Result<(), ParseError> {
    let reject = |element_id: &str, reason: String| {
        Err(ParseError::InvalidJobPriorityDefinition {
            process_id: input.def.id.clone(),
            element_id: element_id.to_string(),
            reason,
        })
    };
    let mut seen = std::collections::BTreeSet::new();
    for site in &input.capture.job_priorities {
        if !site.priority.starts_with('=') && site.priority.parse::<i32>().is_err() {
            return reject(
                &site.owner_id,
                format!(
                    "Expected 'priority' to be a literal integer or a FEEL expression \
                     (starting with '='), but got '{}'.",
                    site.priority
                ),
            );
        }
        let limited = site.node.is_some() || site.owner_tag.as_ref() == "process";
        if limited && !seen.insert(site.node) {
            return reject(
                &site.owner_id,
                "Must have exactly one 'zeebe:jobPriorityDefinition'".to_string(),
            );
        }
    }
    Ok(())
}
