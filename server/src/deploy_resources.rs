//! Parsing of a deployment's resources (BPMN, DMN, forms, generic files).

use nanobpmn_engine_core::ProcessDefinition;
use nanobpmn_engine_core::bpmn::parse_bpmn_with_warnings;

/// The parsed content of a deploy request: BPMN process definitions and DMN
/// decision requirements graphs, each with a map from its id back to the
/// originating resource file name (for the deployment response).
pub(crate) struct ParsedDeploy {
    pub(crate) processes: Vec<ProcessDefinition>,
    pub(crate) process_resource_names: std::collections::HashMap<String, String>,
    pub(crate) decisions: Vec<nanobpmn_engine_core::dmn::DecisionRequirementsGraph>,
    /// DRG id -> resource name.
    pub(crate) drg_resource_names: std::collections::HashMap<String, String>,
    /// Forms (`form-js` `.form` resources) to register. The engine stores them
    /// so `GetFormByKey` can serve the schema; it does not execute forms.
    pub(crate) forms: Vec<nanobpmn_engine_core::FormResource>,
    /// Generic resources (any deployed file that is not a BPMN/DMN/form — e.g. a
    /// Markdown agent prompt). The engine stores them so `GetResourceByKey` /
    /// `searchResources` can serve the content; it does not execute them. For a
    /// generic resource the `resource_id` is its filename (Zeebe parity).
    pub(crate) generic_resources: Vec<nanobpmn_engine_core::GenericResource>,
    /// Deprecated constructs the BPMN resources use, for the log.
    pub(crate) warnings: Vec<String>,
    /// Why each `.xml` resource that does contain a process was rejected as
    /// BPMN, and so became a generic resource. Another release may accept it.
    pub(crate) rejected_xml_models: Vec<String>,
}

/// Parses every deployment resource up front so a deploy is all-or-nothing.
/// A resource whose file name ends in `.dmn` is parsed as a DMN decision
/// requirements graph; a `.form` resource (form-js JSON) is registered as a form
/// (stored, not executed); everything else is parsed as BPMN (`.bpmn` or
/// unnamed). `Err` is `(title, detail)` for a 400 response.
///
/// Collecting (rather than rejecting) forms matters because clients deploy a
/// mixed resource set: `@nanobpm/urban`'s runtime batches processes, decisions
/// and forms into ONE createDeployment call, so BPMN-parsing a form there would
/// abort the whole deploy, the process included. This also matches Camunda/Zeebe,
/// whose createDeployment accepts and stores form resources.
pub(crate) fn parse_deploy_resources(
    resources: &[(String, String)],
) -> Result<ParsedDeploy, (&'static str, String)> {
    let mut processes = Vec::new();
    let mut process_resource_names: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    let mut decisions = Vec::new();
    let mut drg_resource_names: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    let mut forms = Vec::new();
    let mut generic_resources = Vec::new();
    let mut warnings = Vec::new();
    let mut rejected_xml_models = Vec::new();
    // The one BPMN parse of a deployment: it keeps the deprecation warnings of
    // a resource that parses.
    let mut parse_model = |resource_name: &str, xml: &str| {
        let mut found = Vec::new();
        let defs = parse_bpmn_with_warnings(xml, &mut found)?;
        warnings.extend(
            found
                .into_iter()
                .map(|warning| format!("'{resource_name}': {warning}")),
        );
        Ok::<_, nanobpmn_engine_core::bpmn::ParseError>(defs)
    };
    for (resource_name, xml) in resources {
        let lower = resource_name.to_ascii_lowercase();
        if lower.ends_with(".dmn") {
            match nanobpmn_engine_core::dmn::parse_dmn(xml) {
                Ok(drg) => {
                    drg_resource_names.insert(drg.id.clone(), resource_name.clone());
                    decisions.push(drg);
                }
                Err(e) => {
                    return Err((
                        "Invalid DMN",
                        format!("Failed to parse '{resource_name}': {e}."),
                    ));
                }
            }
            continue;
        }
        // Forms (form-js `.form` JSON) are stored, not executed. Extract the
        // form-js document's `id` for versioning/lookup; a form without a string
        // `id` is a client error (mirrors Zeebe, which requires a form id).
        if lower.ends_with(".form") {
            match nanobpmn_engine_core::form_id_of(xml) {
                Some(id) => forms.push(nanobpmn_engine_core::FormResource {
                    id,
                    resource_name: resource_name.clone(),
                    schema: xml.clone(),
                    // The form-js document's optional `versionTag` is matched by
                    // a `versionTag`-bound user-task form (#1193).
                    version_tag: nanobpmn_engine_core::form_version_tag_of(xml),
                }),
                None => {
                    return Err((
                        "Invalid form",
                        format!(
                            "Failed to parse '{resource_name}': not a valid form-js document \
                             (expected a JSON object with a string \"id\")."
                        ),
                    ));
                }
            }
            continue;
        }
        // Resource-type dispatch mirrors Zeebe's transformer order (see
        // `DeploymentTransformer`):
        //   * `.bpmn`  → always BPMN (a parse failure is a client error);
        //   * `.xml`   → BPMN iff it parses as valid BPMN, else a generic resource;
        //   * anything else → a generic resource, whose `resource_id` is its
        //     filename (Zeebe's default resource transformer). The engine stores
        //     generic resources verbatim and serves them by key / `resourceId`.
        if lower.ends_with(".bpmn") {
            match parse_model(resource_name, xml) {
                Ok(defs) => {
                    for def in defs {
                        process_resource_names.insert(def.id.clone(), resource_name.clone());
                        processes.push(def);
                    }
                }
                Err(e) => {
                    return Err((
                        "Invalid BPMN",
                        format!("Failed to parse '{resource_name}': {e}."),
                    ));
                }
            }
            continue;
        }
        // `.xml` is BPMN iff it parses as valid BPMN; otherwise it falls through
        // to generic-resource handling below.
        if lower.ends_with(".xml") {
            match parse_model(resource_name, xml) {
                Ok(defs) => {
                    for def in defs {
                        process_resource_names.insert(def.id.clone(), resource_name.clone());
                        processes.push(def);
                    }
                    continue;
                }
                Err(nanobpmn_engine_core::bpmn::ParseError::NoProcess) => {}
                Err(e) => rejected_xml_models.push(format!("'{resource_name}': {e}")),
            }
        }
        // Generic resource: the filename is the resource id (Zeebe parity).
        generic_resources.push(nanobpmn_engine_core::GenericResource {
            resource_id: resource_name.clone(),
            resource_name: resource_name.clone(),
            content: xml.clone(),
            // The HTTP deploy envelope carries no per-resource `versionTag`
            // metadata yet, so a generic resource deploys untagged (#1193
            // wires the engine-side tag storage a future API field populates).
            version_tag: None,
        });
    }
    Ok(ParsedDeploy {
        processes,
        process_resource_names,
        decisions,
        drg_resource_names,
        forms,
        generic_resources,
        warnings,
        rejected_xml_models,
    })
}
