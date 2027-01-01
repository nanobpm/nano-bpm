use crate::deploy_resources::parse_deploy_resources;

const MINIMAL_BPMN: &str = r#"
      <bpmn:definitions
          xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
        <bpmn:process id="greet">
          <bpmn:startEvent id="s" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

// A form-js form (JSON) as scaffolded by create-urban-app — NOT BPMN.
const GREETING_FORM: &str = r#"{
      "components": [{ "label": "Who", "type": "textfield", "key": "who" }],
      "type": "default",
      "id": "greeting-form",
      "schemaVersion": 16
    }"#;

#[test]
fn form_is_skipped_so_a_mixed_deploy_still_parses_the_process() {
    // Regression for the scaffolded Urban app: `@nanobpm/urban` batches the
    // process AND the form into ONE createDeployment call. The form must be
    // accepted+skipped, not BPMN-parsed (which failed with "no <process>
    // element found" and aborted the whole deploy).
    let parsed = match parse_deploy_resources(&[
        ("greet.bpmn".into(), MINIMAL_BPMN.into()),
        ("greeting.form".into(), GREETING_FORM.into()),
    ]) {
        Ok(p) => p,
        Err((title, detail)) => panic!("expected success, got {title}: {detail}"),
    };
    assert_eq!(parsed.processes.len(), 1, "the process is deployed");
    assert_eq!(parsed.processes[0].id, "greet");
    assert!(parsed.decisions.is_empty(), "a form is not a decision");
    assert!(
        !parsed.process_resource_names.contains_key("greeting-form"),
        "the form is not registered as a process resource"
    );
    assert_eq!(parsed.forms.len(), 1, "the form is collected for storage");
    assert_eq!(parsed.forms[0].id, "greeting-form");
    assert_eq!(parsed.forms[0].resource_name, "greeting.form");
    assert_eq!(
        parsed.forms[0].schema, GREETING_FORM,
        "the raw form-js JSON is stored verbatim"
    );
}

#[test]
fn a_form_only_deploy_is_accepted_and_empty() {
    // Deploying only forms is a no-op for processes/decisions, but the form
    // itself is still collected for storage.
    let parsed = match parse_deploy_resources(&[("greeting.form".into(), GREETING_FORM.into())]) {
        Ok(p) => p,
        Err((title, detail)) => panic!("expected success, got {title}: {detail}"),
    };
    assert!(parsed.processes.is_empty());
    assert!(parsed.decisions.is_empty());
    assert_eq!(parsed.forms.len(), 1);
    assert_eq!(parsed.forms[0].id, "greeting-form");
}

#[test]
fn a_form_without_a_string_id_is_rejected() {
    // A form-js document must carry a string `id` (used for versioning and
    // GetFormByKey lookup); a body lacking one is a client error.
    match parse_deploy_resources(&[(
        "bad.form".into(),
        r#"{ "components": [], "type": "default" }"#.into(),
    )]) {
        Ok(_) => panic!("a form without an id must be rejected"),
        Err((title, detail)) => {
            assert_eq!(title, "Invalid form");
            assert!(detail.contains("bad.form"), "got: {detail}");
        }
    }
}

#[test]
fn a_malformed_bpmn_still_errors() {
    // Guard that tolerating forms did not weaken BPMN validation: a genuine
    // `.bpmn` that is not a process still fails with the BPMN error.
    match parse_deploy_resources(&[("broken.bpmn".into(), "<not-bpmn/>".into())]) {
        Ok(_) => panic!("a malformed BPMN must still be rejected"),
        Err((title, detail)) => {
            assert_eq!(title, "Invalid BPMN");
            assert!(detail.contains("broken.bpmn"), "got: {detail}");
        }
    }
}

#[test]
fn form_extension_match_is_case_insensitive() {
    let parsed = match parse_deploy_resources(&[("Greeting.FORM".into(), GREETING_FORM.into())]) {
        Ok(p) => p,
        Err((title, detail)) => panic!("expected success, got {title}: {detail}"),
    };
    assert!(parsed.processes.is_empty());
}

/// #4663 (review): a deployment reports the deprecated job-priority tag of a
/// `.bpmn` and of an `.xml` resource, and nothing for the current tag.
#[test]
fn a_legacy_job_priority_tag_is_reported_for_every_bpmn_resource() {
    let model = |id: &str, tag: &str| {
        format!(
            r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                 xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
              <bpmn:process id="{id}">
                <bpmn:startEvent id="s" />
                <bpmn:serviceTask id="work">
                  <bpmn:extensionElements>
                    <zeebe:taskDefinition type="w" />
                    <zeebe:{tag} priority="7" />
                  </bpmn:extensionElements>
                </bpmn:serviceTask>
                <bpmn:endEvent id="e" />
                <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="work" />
                <bpmn:sequenceFlow id="f1" sourceRef="work" targetRef="e" />
              </bpmn:process>
            </bpmn:definitions>"#
        )
    };
    let parsed = match parse_deploy_resources(&[
        ("a.bpmn".into(), model("a", "priorityDefinition")),
        ("b.xml".into(), model("b", "priorityDefinition")),
        ("c.bpmn".into(), model("c", "jobPriorityDefinition")),
    ]) {
        Ok(p) => p,
        Err((title, detail)) => panic!("expected success, got {title}: {detail}"),
    };
    assert_eq!(parsed.processes.len(), 3);
    assert_eq!(parsed.warnings.len(), 2, "{:?}", parsed.warnings);
    for (warning, resource) in parsed.warnings.iter().zip(["'a.bpmn'", "'b.xml'"]) {
        assert!(
            warning.starts_with(resource) && warning.contains("zeebe:jobPriorityDefinition"),
            "{warning}"
        );
    }
}
