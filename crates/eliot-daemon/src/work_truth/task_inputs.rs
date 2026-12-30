use super::*;
use crate::common::OrJsonError;
use serde::Serialize;

use eliot_core::api::{
    TASK_RECORD_TEXT_PAGE_BYTES, TaskDefinition, TaskKind, TaskMode, TaskReportScope, TaskResult,
};

pub(crate) fn render_task_definition(
    id: &str,
    rev: i64,
    definition: &TaskDefinition,
    history: Option<&eliot_store::TaskRequestHistory>,
    policy: &SecretPolicy,
) -> Result<String> {
    let encoded = serde_json::to_value(definition)
        .or_json_error(ErrorCode::Internal, "Task definition could not be encoded")?;
    check_record(&encoded, policy)?;
    // A credential removed by an edit must not follow the Task into later cards.
    let original = history
        .and_then(|entry| entry.original.as_deref())
        .filter(|text| !policy.contains_native_secret(text));
    let card = render_card(
        id,
        rev,
        definition,
        history.map(|entry| entry.editor.as_str()),
        original,
        true,
    )?;
    if policy.contains_native_secret(&card) {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "Rendered Task card contains a credential",
        ));
    }
    Ok(card)
}

pub(super) const READING: &str = "\n# Required reading (required_sources)\n";

pub(super) fn render_card(
    id: &str,
    rev: i64,
    definition: &TaskDefinition,
    edited_by: Option<&str>,
    original: Option<&str>,
    include_reading: bool,
) -> Result<String> {
    #[derive(Serialize)]
    struct Header<'a> {
        id: &'a str,
        project_id: &'a str,
        rev: i64,
        edited_by: Option<&'a str>,
        goal: &'a str,
        kind: TaskKind,
        mode: TaskMode,
        class: Option<eliot_core::api::TaskClass>,
        scope: &'a [String],
        checks: &'a [String],
        review: Option<bool>,
        depends: &'a [String],
        constraints: &'a [String],
        required_sources: &'a [String],
    }
    let header = toml::to_string(&Header {
        id,
        project_id: &definition.project_id,
        rev,
        edited_by,
        goal: &definition.goal,
        kind: definition.kind,
        mode: definition.mode,
        class: definition.class,
        scope: &definition.scope,
        checks: &definition.checks,
        review: definition.review,
        depends: &definition.depends,
        constraints: &definition.constraints,
        required_sources: &definition.required_sources,
    })
    .map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Task Markdown header could not be encoded",
        )
    })?;
    let changed = edited_by.is_some() && original != Some(definition.source_request.as_str());
    let heading = if changed { "Current" } else { "Original" };
    let mut text = format!(
        "+++\n{header}+++\n# {heading} request\n{}\n\n# Goal\n{}\n\n# Criteria\n",
        definition.source_request, definition.goal
    );
    for criterion in &definition.criteria {
        text.push_str("- ");
        text.push_str(criterion);
        text.push('\n');
    }
    if include_reading {
        text.push_str(READING);
        text.push_str("Read each document in full before submitting. After context compaction, read them again.\n");
        for path in &definition.required_sources {
            text.push_str(&format!("- `{path}`\n"));
        }
        let architecture = TaskDefinition::ARCHITECTURE;
        if !definition
            .required_sources
            .iter()
            .any(|p| p == architecture)
        {
            text.push_str(&format!(
                "- `{architecture}` if present in this workspace\n"
            ));
        }
    }
    // Bounded input packets must prefer the current revision over history.
    if changed && let Some(original) = original {
        text.push_str("\n# Original request\n");
        text.push_str(original);
        text.push('\n');
    }
    Ok(text)
}

/// Render a bounded next-input packet from the caller's committed Task read.
/// A receipt from an earlier revision or Attempt is never context for this one.
pub(crate) fn render_task_input_context(
    scope: &eliot_core::CommandScope,
    definition: &TaskDefinition,
    history: Option<&eliot_store::TaskRequestHistory>,
    result: Option<&TaskResult>,
    policy: &SecretPolicy,
) -> Result<String> {
    const EVIDENCE_BYTES: usize = 4096;
    const HEADING: &str = "\n\n# Current Task context from Swarm\n";
    const OMITTED: &str =
        "\n[Task context shortened. See the Task card for the complete definition.]\n";

    let evidence = result
        .filter(|result| {
            let recorded = match result {
                TaskResult::Change { scope, .. } | TaskResult::NoChange { scope, .. } => scope,
                TaskResult::Report {
                    scope: TaskReportScope::Attempt(scope),
                    ..
                } => scope,
                TaskResult::Report { .. } => return false,
            };
            recorded.rev == scope.rev && recorded.execution_scope() == scope.execution_scope()
        })
        .map(|result| {
            let encoded = serde_json::to_string(result).or_json_error(
                ErrorCode::Internal,
                "Task context evidence could not be encoded",
            )?;
            Ok::<_, Error>(format!(
                "\n\n# Current Task result evidence excerpt\n{}",
                eliot_core::api::truncate_bytes(policy.payload_text(&encoded), EVIDENCE_BYTES).0
            ))
        })
        .transpose()?
        .unwrap_or_default();
    let brief = render_task_definition(&scope.task, scope.rev, definition, history, policy)?;
    let available = TASK_RECORD_TEXT_PAGE_BYTES - HEADING.len() - evidence.len();
    let mut packet = String::from(HEADING);
    if brief.len() > available {
        packet.push_str(&brief[..brief.floor_char_boundary(available - OMITTED.len())]);
        packet.push_str(OMITTED);
    } else {
        packet.push_str(&brief);
    }
    packet.push_str(&evidence);
    Ok(packet)
}
use eliot_core::ErrorCode;
pub(super) async fn entries(
    git: &GitProbe,
    root: &Path,
    tree: &str,
    deadline: Instant,
) -> Result<Vec<(String, String, String, String)>> {
    let output = git
        .workspace_command(root, &["ls-tree", "-z", tree], deadline)
        .await?;
    if output.code != 0 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "saved task tree is unreadable",
        ));
    }
    let output = String::from_utf8(output.stdout).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "saved task tree is not valid UTF-8",
        )
    })?;
    output
        .split_terminator('\0')
        .map(|entry| {
            let invalid = || {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "saved task tree entry is malformed",
                )
            };
            let (meta, name) = entry.split_once('\t').ok_or_else(invalid)?;
            let mut fields = meta.split(' ');
            let mode = fields.next().ok_or_else(invalid)?;
            let kind = fields.next().ok_or_else(invalid)?;
            let oid = fields.next().ok_or_else(invalid)?;
            Ok((
                mode.to_owned(),
                kind.to_owned(),
                oid.to_owned(),
                name.to_owned(),
            ))
        })
        .collect()
}
