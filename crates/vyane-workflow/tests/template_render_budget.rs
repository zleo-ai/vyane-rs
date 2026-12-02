use std::collections::BTreeMap;

use vyane_workflow::{
    JournalStep, JournalStepStatus, JournalTargetOutput, WORKFLOW_PLAN_MAX_PROMPT_BYTES,
    WorkflowError, render_template,
};

fn succeeded(output: Option<String>, outputs: Option<Vec<JournalTargetOutput>>) -> JournalStep {
    JournalStep {
        status: JournalStepStatus::Success,
        run_ids: Vec::new(),
        output,
        outputs,
        error: None,
        worktrees: Vec::new(),
    }
}

fn render_done(template: &str, output: Option<String>) -> vyane_workflow::WorkflowResult<String> {
    let mut steps = BTreeMap::new();
    steps.insert("done".to_string(), succeeded(output, None));
    render_template(template, "wf", &BTreeMap::new(), &steps)
}

#[test]
fn small_and_empty_templates_render_byte_for_byte() {
    assert_eq!(render_done("", None).expect("empty template"), "");
    assert_eq!(
        render_done("{{steps.done.output}}", Some(String::new())).expect("empty output"),
        ""
    );
    assert_eq!(render_done("keep", None).expect("literal"), "keep");
    assert_eq!(render_done("{{{{", None).expect("escaped braces"), "{{");
    assert_eq!(
        render_done("pre-{{steps.done.output}}-post", Some("body".to_string()))
            .expect("small substitution"),
        "pre-body-post"
    );

    let mut steps = BTreeMap::new();
    steps.insert(
        "draft".to_string(),
        succeeded(Some("draft text".to_string()), None),
    );
    steps.insert(
        "fan".to_string(),
        succeeded(
            None,
            Some(vec![
                JournalTargetOutput {
                    target: "a".to_string(),
                    ok: true,
                    output: Some("A".to_string()),
                },
                JournalTargetOutput {
                    target: "b".to_string(),
                    ok: false,
                    output: None,
                },
                JournalTargetOutput {
                    target: "c".to_string(),
                    ok: true,
                    output: Some("C".to_string()),
                },
            ]),
        ),
    );
    let vars = BTreeMap::from([("topic".to_string(), "rust".to_string())]);
    let rendered = render_template(
        "{{workflow.name}} {{vars.topic}} {{steps.draft.output}}\n{{steps.fan.outputs}}{{{{",
        "wf",
        &vars,
        &steps,
    )
    .expect("existing small template");
    assert_eq!(rendered, "wf rust draft text\n## a\nA\n## c\nC\n{{");
}

#[test]
fn rendered_prompt_exactly_at_plan_budget_succeeds() {
    let template = "={{steps.done.output}}";
    let output = "a".repeat(WORKFLOW_PLAN_MAX_PROMPT_BYTES - 1);
    let rendered = render_done(template, Some(output.clone())).expect("exact plan budget");
    let mut expected = String::from("=");
    expected.push_str(&output);
    assert_eq!(expected.len(), WORKFLOW_PLAN_MAX_PROMPT_BYTES);
    assert_eq!(rendered, expected);
}

#[test]
fn rendered_prompt_one_byte_over_plan_budget_fails_without_echoing_body() {
    let template = "={{steps.done.output}}";
    let marker = "token=secret-value";
    let mut output = String::with_capacity(WORKFLOW_PLAN_MAX_PROMPT_BYTES);
    output.push_str(marker);
    output.push_str(&"x".repeat(WORKFLOW_PLAN_MAX_PROMPT_BYTES - marker.len()));
    assert_eq!(output.len(), WORKFLOW_PLAN_MAX_PROMPT_BYTES);
    assert!(output.contains(marker));

    let error = render_done(template, Some(output)).expect_err("one byte over the plan budget");
    assert_eq!(error.as_str(), "validation");
    let WorkflowError::Validation(report) = &error else {
        panic!("rendered over-budget prompt must be a validation error");
    };
    assert_eq!(
        report.problems,
        vec![format!(
            "rendered workflow prompt exceeds {WORKFLOW_PLAN_MAX_PROMPT_BYTES} bytes"
        )]
    );
    assert!(!error.to_string().contains(marker));
}
