#!/usr/bin/env python3
"""Generate stub trait implementations for the generated REST layer.

The rust-axum router (`nanobpm_gateway_rest::server::new`) requires a single type
that implements every per-tag API trait. Writing those impls by hand (hundreds of
methods) is infeasible and would rot whenever the spec changes, so this script
derives them from the generated trait definitions in
`generated/src/apis/*.rs`.

Every generated method body is `Err(())`, which routes through the server type's
`ErrorHandler` implementation. The hand-written server (server/src/main.rs) maps
that to `501 Not Implemented`, giving a fully routable stub server with no backend
wiring.

Usage:
    gen-stub-server.py <generated-apis-dir> <output-rs-file>
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

TRAIT_RE = re.compile(r"pub trait (?P<name>\w+)<E\b")
HAS_CLAIMS_RE = re.compile(r"^\s*type Claims;", re.MULTILINE)
METHOD_RE = re.compile(
    r"async fn (?P<name>\w+)\((?P<params>[\s\S]*?)\)\s*->\s*Result<\s*(?P<resp>\w+)\s*,\s*E\s*>;"
)

# (module, method) -> body expression that delegates to a hand-written method on
# `ServerImpl` (defined in server/src/main.rs) instead of returning `Err(())`.
# This is how specific operations get wired to the embedded nanobpmn engine while
# every other operation stays a 501 stub. The signatures are still generated, so
# they never drift from the spec.
OVERRIDES: dict[tuple[str, str], str] = {
    ("process_instance", "create_process_instance"): "self.create_process_instance_impl(body).await",
    ("process_instance", "cancel_process_instance"): "self.cancel_process_instance_impl(path_params, body).await",
    ("process_instance", "delete_process_instance"): "self.delete_process_instance_impl(path_params, body).await",
    ("process_instance", "suspend_process_instance"): "self.suspend_process_instance_impl(path_params, body).await",
    ("process_instance", "resume_process_instance"): "self.resume_process_instance_impl(path_params, body).await",
    ("process_instance", "migrate_process_instance"): "self.migrate_process_instance_impl(path_params, body).await",
    ("process_instance", "modify_process_instance"): "self.modify_process_instance_impl(path_params, body).await",
    ("job", "complete_job"): "self.complete_job_impl(path_params, body).await",
    ("resource", "create_deployment"): "self.create_deployment_impl(body).await",
    ("resource", "get_resource"): "self.get_resource_impl(path_params).await",
    ("resource", "get_resource_content"): "self.get_resource_content_impl(path_params).await",
    ("resource", "get_resource_content_binary"): "self.get_resource_content_binary_impl(path_params).await",
    ("resource", "search_resources"): "self.search_resources_impl(body).await",
    ("decision_definition", "evaluate_decision"): "self.evaluate_decision_impl(body).await",
    ("decision_definition", "get_decision_definition"): "self.get_decision_definition_impl(path_params).await",
    ("decision_definition", "get_decision_definition_xml"): "self.get_decision_definition_xml_impl(path_params).await",
    ("decision_definition", "search_decision_definitions"): "self.search_decision_definitions_impl(body).await",
    ("decision_requirements", "get_decision_requirements"): "self.get_decision_requirements_impl(path_params).await",
    ("decision_requirements", "get_decision_requirements_xml"): "self.get_decision_requirements_xml_impl(path_params).await",
    ("decision_requirements", "search_decision_requirements"): "self.search_decision_requirements_impl(body).await",
    ("decision_instance", "get_decision_instance"): "self.get_decision_instance_impl(path_params).await",
    ("decision_instance", "delete_decision_instance"): "self.delete_decision_instance_impl(path_params, body).await",
    ("decision_instance", "search_decision_instances"): "self.search_decision_instances_impl(body).await",
    ("form", "get_form_by_key"): "self.get_form_by_key_impl(path_params).await",
    ("job", "activate_jobs"): "self.activate_jobs_impl(body).await",
    ("job", "fail_job"): "self.fail_job_impl(path_params, body).await",
    ("job", "throw_job_error"): "self.throw_job_error_impl(path_params, body).await",
    ("job", "update_job"): "self.update_job_impl(path_params, body).await",
    ("incident", "resolve_incident"): "self.resolve_incident_impl(path_params, body).await",
    ("incident", "get_incident"): "self.get_incident_impl(path_params).await",
    ("audit_log", "get_audit_log"): "self.get_audit_log_impl(path_params).await",
    ("audit_log", "search_audit_logs"): "self.search_audit_logs_impl(body).await",
    ("user_task", "search_user_task_audit_logs"): "self.search_user_task_audit_logs_impl(path_params, body).await",
    ("incident", "search_incidents"): "self.search_incidents_impl(body).await",
    ("process_instance", "search_process_instances"): "self.search_process_instances_impl(body).await",
    ("process_definition", "search_process_definitions"): "self.search_process_definitions_impl(body).await",
    ("process_definition", "get_process_definition"): "self.get_process_definition_impl(path_params).await",
    ("process_definition", "get_process_definition_xml"): "self.get_process_definition_xml_impl(path_params).await",
    ("process_definition", "get_start_process_form"): "self.get_start_process_form_impl(path_params).await",
    ("process_definition", "suspend_process_definitions"): "self.suspend_process_definitions_impl(body).await",
    ("resource", "delete_resource"): "self.delete_resource_impl(path_params, body).await",
    ("process_definition", "resume_process_definitions"): "self.resume_process_definitions_impl(body).await",
    ("job", "search_jobs"): "self.search_jobs_impl(body).await",
    ("process_instance", "get_process_instance"): "self.get_process_instance_impl(path_params).await",
    ("element_instance", "create_element_instance_variables"): "self.create_element_instance_variables_impl(path_params, body).await",
    ("element_instance", "get_element_instance"): "self.get_element_instance_impl(path_params).await",
    ("element_instance", "search_element_instances"): "self.search_element_instances_impl(body).await",
    ("element_instance", "search_element_instance_incidents"): "self.search_element_instance_incidents_impl(path_params, body).await",
    ("process_instance", "get_process_instance_sequence_flows"): "self.get_process_instance_sequence_flows_impl(path_params).await",
    ("process_instance", "get_process_instance_wait_state_statistics"): "self.get_process_instance_wait_state_statistics_impl(path_params).await",
    ("exporting", "get_exporting_status"): "self.get_exporting_status_impl().await",
    ("system", "get_usage_metrics"): "self.get_usage_metrics_impl(query_params).await",
    ("exporting", "pause_exporting"): "self.pause_exporting_impl(query_params).await",
    ("exporting", "resume_exporting"): "self.resume_exporting_impl().await",
    ("clock", "reset_clock"): "self.reset_clock_impl().await",
    ("process_definition", "get_process_definition_statistics"): "self.get_process_definition_statistics_impl(path_params, body).await",
    ("process_definition", "get_process_definition_instance_statistics"): "self.get_process_definition_instance_statistics_impl(body).await",
    ("process_definition", "get_process_definition_instance_version_statistics"): "self.get_process_definition_instance_version_statistics_impl(body).await",
    ("process_instance", "get_process_instance_statistics"): "self.get_process_instance_statistics_impl(path_params).await",
    ("process_instance", "get_process_instance_call_hierarchy"): "self.get_process_instance_call_hierarchy_impl(path_params).await",
    ("incident", "get_process_instance_statistics_by_definition"): "self.get_process_instance_statistics_by_definition_impl(body).await",
    ("incident", "get_process_instance_statistics_by_error"): "self.get_process_instance_statistics_by_error_impl(body).await",
    ("secret", "list_secrets"): "self.list_secrets_impl().await",
    ("element_instance", "search_element_instance_wait_states"): "self.search_element_instance_wait_states_impl(body).await",
    ("message", "publish_message"): "self.publish_message_impl(body).await",
    ("signal", "broadcast_signal"): "self.broadcast_signal_impl(body).await",
    ("message", "correlate_message"): "self.correlate_message_impl(body).await",
    ("message_subscription", "search_message_subscriptions"): "self.search_message_subscriptions_impl(body).await",
    ("message_subscription", "search_correlated_message_subscriptions"): "self.search_correlated_message_subscriptions_impl(body).await",
    ("variable", "search_variables"): "self.search_variables_impl(query_params, body).await",
    ("variable", "get_variable"): "self.get_variable_impl(path_params).await",
    ("cluster", "get_topology"): "self.get_topology_impl().await",
    ("cluster", "get_status"): "self.get_status_impl().await",
    ("license", "get_license"): "self.get_license_impl().await",
    ("process_definition", "get_process_definition_message_subscription_statistics"): "self.get_process_definition_message_subscription_statistics_impl(body).await",
    ("user_task", "search_user_tasks"): "self.search_user_tasks_impl(body).await",
    ("user_task", "assign_user_task"): "self.assign_user_task_impl(path_params, body).await",
    ("user_task", "complete_user_task"): "self.complete_user_task_impl(path_params, body).await",
    ("user_task", "get_user_task"): "self.get_user_task_impl(path_params).await",
    ("user_task", "get_user_task_form"): "self.get_user_task_form_impl(path_params).await",
    ("user_task", "unassign_user_task"): "self.unassign_user_task_impl(path_params).await",
    ("user_task", "update_user_task"): "self.update_user_task_impl(path_params, body).await",
    # --- BEGIN issue-905 batch-operations delegations ---
    ("batch_operation", "get_batch_operation"): "self.get_batch_operation_impl(path_params).await",
    ("batch_operation", "search_batch_operations"): "self.search_batch_operations_impl(body).await",
    ("batch_operation", "search_batch_operation_items"): "self.search_batch_operation_items_impl(body).await",
    ("batch_operation", "suspend_batch_operation"): "self.suspend_batch_operation_impl(path_params).await",
    ("batch_operation", "resume_batch_operation"): "self.resume_batch_operation_impl(path_params).await",
    ("batch_operation", "cancel_batch_operation"): "self.cancel_batch_operation_impl(path_params).await",
    ("process_instance", "cancel_process_instances_batch_operation"): "self.cancel_process_instances_batch_operation_impl(body).await",
    ("process_instance", "delete_process_instances_batch_operation"): "self.delete_process_instances_batch_operation_impl(body).await",
    ("process_instance", "resolve_incidents_batch_operation"): "self.resolve_incidents_batch_operation_impl(body).await",
    ("process_instance", "migrate_process_instances_batch_operation"): "self.migrate_process_instances_batch_operation_impl(body).await",
    ("process_instance", "suspend_process_instances_batch_operation"): "self.suspend_process_instances_batch_operation_impl(body).await",
    ("process_instance", "resume_process_instances_batch_operation"): "self.resume_process_instances_batch_operation_impl(body).await",
    ("decision_instance", "delete_decision_instances_batch_operation"): "self.delete_decision_instances_batch_operation_impl(body).await",
    ("process_instance", "modify_process_instances_batch_operation"): "self.modify_process_instances_batch_operation_impl(body).await",
    # --- END issue-905 batch-operations delegations ---
    # --- BEGIN issue-906 cluster-variables delegations ---
    ("cluster_variable", "create_global_cluster_variable"): "self.create_global_cluster_variable_impl(body).await",
    ("cluster_variable", "create_tenant_cluster_variable"): "self.create_tenant_cluster_variable_impl(path_params, body).await",
    ("cluster_variable", "update_global_cluster_variable"): "self.update_global_cluster_variable_impl(path_params, body).await",
    ("cluster_variable", "update_tenant_cluster_variable"): "self.update_tenant_cluster_variable_impl(path_params, body).await",
    ("cluster_variable", "get_global_cluster_variable"): "self.get_global_cluster_variable_impl(path_params).await",
    ("cluster_variable", "get_tenant_cluster_variable"): "self.get_tenant_cluster_variable_impl(path_params).await",
    ("cluster_variable", "delete_global_cluster_variable"): "self.delete_global_cluster_variable_impl(path_params).await",
    ("cluster_variable", "delete_tenant_cluster_variable"): "self.delete_tenant_cluster_variable_impl(path_params).await",
    ("cluster_variable", "search_cluster_variables"): "self.search_cluster_variables_impl(query_params, body).await",
    # #3277: global user-task listeners (replicated engine state).
    ("global_listener", "create_global_task_listener"): "self.create_global_task_listener_impl(body).await",
    ("global_listener", "get_global_task_listener"): "self.get_global_task_listener_impl(path_params).await",
    ("global_listener", "update_global_task_listener"): "self.update_global_task_listener_impl(path_params, body).await",
    ("global_listener", "delete_global_task_listener"): "self.delete_global_task_listener_impl(path_params).await",
    ("global_listener", "search_global_task_listeners"): "self.search_global_task_listeners_impl(body).await",
    # --- END issue-906 cluster-variables delegations ---
    # --- BEGIN issue-984 agent-instances (S5) delegations ---
    ("agent_instance", "create_agent_instance"): "self.create_agent_instance_impl(body).await",
    ("agent_instance", "get_agent_instance"): "self.get_agent_instance_impl(path_params).await",
    ("agent_instance", "update_agent_instance"): "self.update_agent_instance_impl(path_params, body).await",
    ("agent_instance", "search_agent_instances"): "self.search_agent_instances_impl(body).await",
    ("agent_instance", "search_agent_instance_history"): "self.search_agent_instance_history_impl(path_params, body).await",
    # --- END issue-984 agent-instances (S5) delegations ---
    # --- BEGIN issue-907 jobs & job-statistics delegations ---
    ("job", "update_jobs_batch_operation"): "self.update_jobs_batch_operation_impl(body).await",
    ("job", "get_global_job_statistics"): "self.get_global_job_statistics_impl(query_params).await",
    ("job", "get_job_type_statistics"): "self.get_job_type_statistics_impl(body).await",
    ("job", "get_job_worker_statistics"): "self.get_job_worker_statistics_impl(body).await",
    ("job", "get_job_time_series_statistics"): "self.get_job_time_series_statistics_impl(body).await",
    ("job", "get_job_error_statistics"): "self.get_job_error_statistics_impl(body).await",
    # --- END issue-907 jobs & job-statistics delegations ---
    # --- BEGIN issue-908 expression & conditional delegations ---
    ("expression", "evaluate_expression"): "self.evaluate_expression_impl(body).await",
    ("conditional", "evaluate_conditionals"): "self.evaluate_conditionals_impl(body).await",
    # --- END issue-908 expression & conditional delegations ---
    # --- BEGIN issue-909 ad-hoc activities delegations ---
    ("ad_hoc_sub_process", "activate_ad_hoc_sub_process_activities"): "self.activate_ad_hoc_sub_process_activities_impl(path_params, body).await",
    # --- END issue-909 ad-hoc activities delegations ---
    # --- BEGIN issue-2905 documents delegations ---
    ("document", "create_document"): "self.create_document_impl(query_params, body).await",
    ("document", "create_documents"): "self.create_documents_impl(query_params, body).await",
    ("document", "get_document"): "self.get_document_impl(path_params, query_params).await",
    ("document", "delete_document"): "self.delete_document_impl(path_params, query_params).await",
    ("document", "create_document_link"): "self.create_document_link_impl(host, path_params, query_params, body).await",
    # --- END issue-2905 documents delegations ---
}

# #2702: every operation of the identity tags delegates to its hand-written
# `<method>_impl` in `server/src/identity_api.rs`, which returns
# `Result<Response, ProblemDetail>`; `respond` turns a problem into the
# operation's own error variant (see `render_from_problem`). The delegation is
# derived from the generated signature, so a new identity operation in the
# spec fails to compile until its `_impl` exists, never silently 501s.
IDENTITY_MODULES = (
    "user",
    "group",
    "role",
    "tenant",
    "mapping_rule",
    "authorization",
    "authentication",
)

# The generated parameters an identity `_impl` receives, in order.
IDENTITY_ARGS = ("claims", "path_params", "query_params", "body")


def identity_override(module: str, name: str, params: str) -> str | None:
    if module not in IDENTITY_MODULES:
        return None
    present = [a for a in IDENTITY_ARGS if re.search(rf"\b{a}\s*:", params)]
    args = ", ".join(present)
    return f"crate::identity_api::respond(self.{name}_impl({args}).await)"


ENUM_RE = re.compile(r"pub enum (?P<name>\w+Response)\s*\{(?P<body>[\s\S]*?)\n\}")
OK_VARIANT_RE = re.compile(
    r"\n\s*(?P<variant>Status2\d\d_\w+)(?:\s*\(\s*(?P<payload>models::\w+)\s*\))?\s*(?:,|\Z)"
)
PROBLEM_VARIANT_RE = re.compile(r"\n\s*(?P<variant>Status(?P<status>\d{3})_\w+)\s*\(\s*models::ProblemDetail\s*\)")


def render_from_problem(module: str, source: str) -> list[str]:
    """`impl FromProblem` and `impl FromOk` for every response enum of the
    module: a problem becomes the variant declared for its status, else the
    declared 500, else `Err(())` (the server's 501); a success value becomes
    the single 2xx variant. Derived from the generated enums, so the
    status -> variant table cannot drift from the spec."""
    out: list[str] = []
    for m in ENUM_RE.finditer(source):
        variants = {
            v.group("status"): v.group("variant")
            for v in PROBLEM_VARIANT_RE.finditer(m.group("body"))
        }
        arms = "".join(
            f"            {status} => Ok(Self::{variant}(p)),\n"
            for status, variant in sorted(variants.items())
        )
        fallback = (
            f"Ok(Self::{variants['500']}(p))" if "500" in variants else "Err(())"
        )
        out.append(
            f"impl crate::identity_api::FromProblem for apis::{module}::{m.group('name')} {{\n"
            f"    fn from_problem(p: models::ProblemDetail) -> Result<Self, ()> {{\n"
            f"        match p.status {{\n"
            f"{arms}"
            f"            _ => {fallback},\n"
            f"        }}\n"
            f"    }}\n"
            f"}}\n"
        )
        ok = OK_VARIANT_RE.search(m.group("body"))
        if ok is None:
            raise SystemExit(f"{module}::{m.group('name')}: no 2xx variant")
        payload = ok.group("payload")
        ctor = f"Self::{ok.group('variant')}" + ("(v)" if payload else "")
        out.append(
            f"impl crate::identity_api::FromOk for apis::{module}::{m.group('name')} {{\n"
            f"    type Ok = {payload or '()'};\n"
            f"    fn from_ok({'v' if payload else '_'}: Self::Ok) -> Self {{\n"
            f"        {ctor}\n"
            f"    }}\n"
            f"}}\n"
        )
    return out


HEADER = """// @generated by gateway-rust/scripts/gen-stub-server.py - DO NOT EDIT.
//
// Stub implementations of every generated API trait for `crate::ServerImpl`.
// Each method returns `Err(())`, which the server's ErrorHandler maps to a
// 501 Not Implemented response, EXCEPT for the operations listed in OVERRIDES
// (wired to the embedded nanobpmn engine). Regenerate with `make generate`.
#![allow(unused_variables, unused_imports, clippy::all)]

use async_trait::async_trait;
use axum::extract::*;
use axum_extra::extract::CookieJar;
use bytes::Bytes;
use nanobpm_gateway_rest::{apis, models, types::*};
use headers::Host;
use http::Method;

use crate::ServerImpl;
"""


def observed_search(name: str, body: str) -> str:
    """Wraps every hand-written search route in `search::observe_route`, which
    logs a slow one with its wait time apart from its query time (#4392). Done
    here so a new search route cannot be left out."""
    if not name.startswith("search_") or not body.startswith("self.") or not body.endswith(".await"):
        return body
    head, *rest = name.split("_")
    route = head + "".join(w.capitalize() for w in rest)
    return f'crate::search::observe_route("{route}", {body.removesuffix(".await")}).await'


def render_trait_impl(module: str, source: str) -> str | None:
    trait_match = TRAIT_RE.search(source)
    if not trait_match:
        return None
    trait = trait_match.group("name")
    has_claims = bool(HAS_CLAIMS_RE.search(source))

    methods: list[str] = []
    for m in METHOD_RE.finditer(source):
        name = m.group("name")
        params = m.group("params").rstrip()
        resp = m.group("resp")
        body = OVERRIDES.get((module, name)) or identity_override(module, name, params) or "Err(())"
        body = observed_search(name, body)
        methods.append(
            f"    async fn {name}({params}\n"
            f"    ) -> Result<apis::{module}::{resp}, ()> {{\n"
            f"        {body}\n"
            f"    }}\n"
        )

    if not methods:
        return None

    body = "\n".join(methods)
    from_problem = (
        "\n" + "\n".join(render_from_problem(module, source))
        if module in IDENTITY_MODULES
        else ""
    )
    # #2700: the generated handlers' claims are the request's authenticated
    # caller (`crate::RestCaller`), never a hardcoded `()`.
    claims = "    type Claims = crate::RestCaller;\n\n" if has_claims else ""
    return (
        f"#[async_trait]\n"
        f"impl apis::{module}::{trait}<()> for ServerImpl {{\n"
        f"{claims}{body}}}\n"
        f"{from_problem}"
    )


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(f"usage: {argv[0]} <generated-apis-dir> <output-rs-file>", file=sys.stderr)
        return 2

    apis_dir = Path(argv[1]).resolve()
    output = Path(argv[2]).resolve()
    if not apis_dir.is_dir():
        print(f"generated apis dir not found: {apis_dir}", file=sys.stderr)
        return 1

    impls: list[str] = []
    trait_count = 0
    for src in sorted(apis_dir.glob("*.rs")):
        if src.stem == "mod":
            continue
        rendered = render_trait_impl(src.stem, src.read_text(encoding="utf-8"))
        if rendered is not None:
            impls.append(rendered)
            trait_count += 1

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(HEADER + "\n" + "\n".join(impls), encoding="utf-8")
    print(f"Generated stub impls for {trait_count} API traits -> {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
