//! #1306 regression guard: every durable by-key REST / operator mutation
//! must flow through the canonical Raft-aware funnel
//! [`ServerImpl::apply_partition_command`] (or `apply_create_command`),
//! never a direct `engine…apply_command_at` / `engine…apply_command` inside
//! a handler. A direct local apply while Raft is enabled never enters the
//! partition's replicated log, so a leader failover silently loses the
//! acknowledged write — the exact defect #1305 fixed for standalone decision
//! evaluate / delete. This test pins the complete set of production functions
//! allowed to call either direct-apply API (`Journal::apply_command_at` and
//! the clock-implicit `Journal::apply_command`) directly; a new durable
//! mutation handler that applies on the engine itself adds a name the
//! allowlist does not contain and fails here until it either routes through
//! the helper or is consciously added with a justification.

/// Production functions permitted to call a direct-apply API
/// (`apply_command_at` / `apply_command`) directly, each paired with the
/// reason it is NOT a #1306 violation. Entries are `Type::method` (or the
/// bare name for a free function such as `main`) so two same-named methods
/// on different types cannot share one exemption: scoping the entry to its
/// enclosing type keeps the justification attached to exactly the function
/// it was written for.
const ALLOWED: &[&str] = &[
    // The canonical Raft-aware funnels themselves.
    "ServerImpl::apply_partition_command_inner",
    // #1661: reconciles the lenient-completion flag on a journal that is its
    // partition's ONLY replica — called solely on a single node (boot) and
    // from the non-Raft tick branch; the Raft path proposes the same command
    // through the log (`reconcile_lenient_completion_via_raft`).
    "reconcile_lenient_completion_local",
    "ServerImpl::apply_create_command",
    // The single non-Raft fallback every job/stream mutation handler routes
    // its direct apply through (confining the apply to this one small helper,
    // not each whole handler body, is what secures the failure mode — a new
    // unconditional `apply_command_at` added inside `complete_job_impl` et al.
    // is NOT allowlisted and fails here). #1306.
    "ServerImpl::apply_job_command_direct_with",
    // #4902: the non-Raft release of an undelivered activation; it compares the
    // activation and ends its lock in one engine turn. Raft proposes instead.
    "ServerImpl::end_activation_direct",
    // The single non-Raft fallback every instance-creation handler routes its
    // direct apply through (the create analogue of the job helper above): it
    // confines the create handlers' direct apply to this one helper, so a new
    // unconditional `apply_command_at` added inside `create_process_instance_impl`,
    // `create_forwarded`, or `create_for_stream` is NOT allowlisted and fails
    // here. `apply_create_instance_direct` is a free function, keyed by its
    // bare name. #1308.
    "apply_create_instance_direct",
    // The periodic timer tick drives led partitions through Raft
    // (`tick_partition_via_raft`) and applies locally only when Raft is off
    // (`TickPath::Local`). The background loop in `main` is a thin driver
    // around `ServerImpl::clock_tick` (#2054).
    "ServerImpl::clock_tick",
    // Startup demo-process seed on a fresh deployment partition
    // (`journals[0].apply_command(Command::DeployProcess)`): runs once at
    // bootstrap before the node serves traffic, is re-derived from the
    // durable log on every restart, and is replicated to peers via the stage-1
    // deployment broadcast — never a client-acknowledged by-key mutation.
    // Scoped to `ServerImpl::new` so the unrelated `ClusterVariables::new`
    // constructor cannot inherit this exemption.
    "ServerImpl::new",
    // The deployment partition-0 owner path (`deploy_resources_locally*`):
    // deployment is topology-guarded (`topology().is_local(0)`) and the
    // applied events are broadcast to every peer (`broadcast_deployment`), so
    // the definitions replicate cluster-wide without a per-key Raft propose.
    // Uses the clock-implicit `apply_command` for the batched resource/DRG/
    // form/generic-resource commands.
    "ServerImpl::deploy_resources_locally_with_forms",
    // Process-definition suspend/resume (#2177) is a deployment-class
    // write on the same partition-0 owner path: topology-guarded
    // (`topology().is_local(0)`), serialized with deploys through
    // `deploy_pipeline`, and fanned out exactly like a deployment
    // (`replicate_deployment` / `install_into_raft_replicas` /
    // `broadcast_deployment`).
    "ServerImpl::apply_definition_suspension_local",
    // Resource deletion (#1954): the same deployment-class partition-0
    // owner path as a definition suspension — owner-guarded, serialized
    // through `deploy_pipeline`, proposed through Raft when deploys go
    // through Raft, and fanned out like a deployment. Its partition-0
    // steps (#2447: opening the attempt, deciding, aborting) commit
    // through this one helper.
    "ServerImpl::apply_on_deploy_partition",
    // Its kind-preserving body (#2702): the same owner path, keeping the
    // engine rejection class for identity commands.
    "ServerImpl::apply_on_deploy_partition_kinded",
    // The partition-indexed Raft-aware funnel the cross-partition routing
    // pump (`correlate_message_everywhere`, `drive_subscription_routing`)
    // applies through: proposes via the target's Raft leader, applies
    // locally only when Raft is off. #1307.
    "ServerImpl::apply_routed_command",
    // The non-Raft branch of `apply_routed_command`, factored out so a
    // detached task can own a signal broadcast's apply (#2181). Only
    // reached when Raft is off.
    "ServerImpl::apply_direct",
    // `activate_on` is an intentional leader-local activation step.
    "ServerImpl::activate_on",
];

fn enclosing_fn_name(line: &str) -> Option<String> {
    let t = line.trim_start();
    let rest = t
        .strip_prefix("pub(crate) ")
        .or_else(|| t.strip_prefix("pub "))
        .unwrap_or(t);
    let rest = rest.strip_prefix("async ").unwrap_or(rest);
    let rest = rest.strip_prefix("fn ")?;
    let name: String = rest
        .chars()
        .take_while(|c| c.is_alphanumeric() || *c == '_')
        .collect();
    if name.is_empty() { None } else { Some(name) }
}

/// The `Type` of an `impl Type {` opener, so a method can be keyed as
/// `Type::method`. Returns `None` for a trait impl (`impl Trait for Type`)
/// or a non-impl line — the guard only needs the concrete inherent-impl
/// case the allowlist uses.
fn impl_type_name(line: &str) -> Option<String> {
    let t = line.trim_start();
    if !t.starts_with("impl ") || !t.ends_with('{') {
        return None;
    }
    let body = t.strip_prefix("impl ")?.strip_suffix('{')?.trim();
    // A trait impl (`impl Trait for Type`) has no single enclosing type the
    // allowlist keys on; treat it as untracked.
    if body.contains(" for ") {
        return None;
    }
    let name: String = body
        .chars()
        .take_while(|c| c.is_alphanumeric() || *c == '_')
        .collect();
    if name.is_empty() { None } else { Some(name) }
}

/// True when `line` calls either direct-apply API, in either receiver form:
/// the method form `x.apply_command_at(..)` / `x.apply_command(..)` and the
/// leading-dot-free UFCS form `Journal::apply_command_at(journal, ..)` /
/// `Journal::apply_command(journal, ..)`. Matching the call token
/// independently of receiver syntax is what keeps a UFCS call from slipping
/// past the guard. `apply_command` is a strict prefix of
/// `apply_command_at`, so a token boundary check on `apply_command_at`
/// runs first and `apply_command` only matches when not already part of an
/// `apply_command_at` token.
fn is_direct_apply_call(line: &str) -> bool {
    contains_call_token(line, "apply_command_at")
        || contains_call_token(line, "apply_command_ref_at")
        || contains_call_token(line, "apply_command")
}

/// True when `line` contains a call to `token` used as either
/// `.token(` (method / enum-variant receiver) or `::token(` (UFCS /
/// associated-function). Requiring the `.`/`::` receiver prefix and the `(`
/// call paren keeps prose mentions and non-call uses from matching.
fn contains_call_token(line: &str, token: &str) -> bool {
    let method = format!(".{token}(");
    let ufcs = format!("::{token}(");
    line.contains(&method) || line.contains(&ufcs)
}

/// Every production (non-`#[cfg(test)]`-module) line of `src` matching
/// `is_call` whose enclosing `Type::method` (or bare fn name) is not in
/// `allowed`, as `(1-based line, key)`. Shared by the source-scan guards over
/// `main.rs` (this one and `bare_spawn_caller_guard`, #2801).
pub(super) fn offending_sites(
    src: &str,
    is_call: impl Fn(&str) -> bool,
    allowed: &[&str],
) -> Vec<(usize, String)> {
    let lines: Vec<&str> = src.lines().collect();

    // Mark every line that lives inside a top-level `#[cfg(test)]` module so
    // the guard inspects production code only (and ignores its own text).
    let mut in_test = vec![false; lines.len()];
    let mut i = 0usize;
    while i < lines.len() {
        if lines[i] == "#[cfg(test)]" {
            let mut j = i + 1;
            while j < lines.len()
                && j <= i + 3
                && !lines[j].starts_with("mod ")
                && !lines[j].starts_with("pub mod ")
            {
                j += 1;
            }
            let is_mod = j < lines.len()
                && (lines[j].starts_with("mod ") || lines[j].starts_with("pub mod "));
            if is_mod && lines[j].trim_end().ends_with('{') {
                // Inline module: everything up to its column-0 closing brace.
                let mut k = j;
                while k < lines.len() && lines[k] != "}" {
                    in_test[k] = true;
                    k += 1;
                }
                if k < lines.len() {
                    in_test[k] = true;
                }
                i = k + 1;
                continue;
            }
        }
        i += 1;
    }

    let mut offenders: Vec<(usize, String)> = Vec::new();
    for (idx, line) in lines.iter().enumerate() {
        // Match both direct-apply APIs (the explicit-instant
        // `apply_command_at` and the clock-implicit `apply_command`) in
        // either receiver form — method (`.apply_command_at(`) or UFCS
        // (`Journal::apply_command_at(`) — so a durable handler cannot
        // bypass the guard by spelling the call without a leading dot.
        if in_test[idx] || !is_call(line) {
            continue;
        }
        // Walk back to the nearest enclosing fn and the nearest enclosing
        // `impl Type {` so the allowlist key is `Type::method` (or the bare
        // fn name for a free function). Scoping to the type keeps a
        // same-named method on another type from inheriting this function's
        // exemption.
        let mut fn_name: Option<String> = None;
        let mut ty_name: Option<String> = None;
        for b in (0..=idx).rev() {
            if in_test[b] {
                continue;
            }
            if fn_name.is_none()
                && let Some(n) = enclosing_fn_name(lines[b])
            {
                fn_name = Some(n);
                continue;
            }
            // A column-0 `}` closes the innermost enclosing item. Once the
            // fn is known, that item is the fn's body if the fn is free
            // standing, or the `impl` block if the fn is a method — either
            // way any `impl` opener further back belongs to an outer scope
            // and must not be attributed to this fn. Resetting here keeps a
            // free function (e.g. `main`) from being mis-scoped to a
            // lingering `impl` opener above it.
            if fn_name.is_some() && lines[b] == "}" {
                ty_name = None;
                break;
            }
            if ty_name.is_none()
                && let Some(t) = impl_type_name(lines[b])
            {
                ty_name = Some(t);
            }
            if fn_name.is_some() && ty_name.is_some() {
                break;
            }
        }
        let key = match (ty_name, fn_name) {
            (Some(t), Some(f)) => format!("{t}::{f}"),
            (None, Some(f)) => f,
            _ => String::from("<unknown>"),
        };
        if !allowed.contains(&key.as_str()) {
            offenders.push((idx + 1, key));
        }
    }
    offenders
}

#[test]
fn no_direct_engine_apply_in_durable_mutation_handlers() {
    let offenders = {
        let mut offenders = offending_sites(include_str!("main.rs"), is_direct_apply_call, ALLOWED);
        for (_, src) in crate::search::FAMILY_SOURCES
            .iter()
            .chain(crate::rest::AREA_SOURCES)
            .chain(&[("signal_broadcast.rs", include_str!("signal_broadcast.rs"))])
        {
            offenders.extend(offending_sites(src, is_direct_apply_call, ALLOWED));
        }
        offenders
    };
    assert!(
        offenders.is_empty(),
        "direct `apply_command_at`/`apply_command` in non-allowlisted production function(s): \
             {offenders:?}. Route durable by-key mutations through \
             `ServerImpl::apply_partition_command` so the write is replicated through Raft before \
             it is acknowledged (#1306). If the call is a legitimate Raft-guarded or \
             engine-internal exception, add it to ALLOWED with a reason."
    );
}

#[test]
fn direct_apply_call_matches_method_and_ufcs_forms() {
    // Method receiver form.
    assert!(is_direct_apply_call(
        "match engine.apply_command_at(command, now_millis()) {"
    ));
    assert!(is_direct_apply_call(
        "    journal.apply_command(command, now_millis())"
    ));
    // Leading-dot-free UFCS form — the bypass the guard must not miss.
    assert!(is_direct_apply_call(
        "Journal::apply_command_at(journal, command, now_millis())"
    ));
    assert!(is_direct_apply_call(
        "Journal::apply_command(journal, command)"
    ));
    // `apply_command` is a prefix of `apply_command_at`; both still match.
    assert!(is_direct_apply_call(
        "engine.apply_command_at(*command, now)"
    ));
    // Non-calls and unrelated tokens must not match.
    assert!(!is_direct_apply_call(
        "// apply_command_at is the direct-apply API"
    ));
    assert!(!is_direct_apply_call("let apply_command_at = 1;"));
    assert!(!is_direct_apply_call("engine.apply_command_batch(command)"));
}

#[test]
fn impl_type_name_scopes_method_to_its_type() {
    assert_eq!(
        impl_type_name("impl ServerImpl {"),
        Some("ServerImpl".to_string())
    );
    assert_eq!(
        impl_type_name("impl ClusterVariableStore {"),
        Some("ClusterVariableStore".to_string())
    );
    // Trait impls and non-impl lines are untracked.
    assert_eq!(
        impl_type_name("impl AsRef<ServerImpl> for ServerImpl {"),
        None
    );
    assert_eq!(impl_type_name("fn main() {"), None);
}

#[test]
fn allowlist_keys_are_type_scoped() {
    // Every allowlisted method is scoped to `ServerImpl`; only free functions
    // are keyed by their bare name. This is what stops the unrelated
    // `ClusterVariableStore::new` from inheriting the `ServerImpl::new`
    // exemption. Keep this set of bare-name free functions explicit so a new
    // *method* entry cannot silently slip in unscoped.
    const BARE_FREE_FNS: &[&str] = &[
        "apply_create_instance_direct",
        "reconcile_lenient_completion_local",
    ];
    for entry in ALLOWED {
        if BARE_FREE_FNS.contains(entry) {
            continue;
        }
        assert!(
            entry.starts_with("ServerImpl::"),
            "allowlist entry `{entry}` must be type-scoped (`Type::method`)"
        );
    }
    assert!(ALLOWED.contains(&"ServerImpl::new"));
    assert!(!ALLOWED.contains(&"new"));
    // The create fallback is allowlisted by its bare free-function name and
    // the three create handlers that now route through it are NOT (so a new
    // direct apply inside them is caught by the guard). #1308.
    assert!(ALLOWED.contains(&"apply_create_instance_direct"));
    assert!(!ALLOWED.contains(&"ServerImpl::create_process_instance_impl"));
    assert!(!ALLOWED.contains(&"ServerImpl::create_forwarded"));
    assert!(!ALLOWED.contains(&"ServerImpl::create_for_stream"));
}
