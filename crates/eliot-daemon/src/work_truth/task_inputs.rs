use super::*;
use crate::common::OrJsonError;
use serde::Serialize;
use std::collections::BTreeMap;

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
    // A credential removed by an edit must not follow the Task into later cards.
    let original = history
        .and_then(|entry| entry.original.as_deref())
        .filter(|text| !policy.contains_native_secret(text));
    render_card(
        id,
        rev,
        definition,
        history.map(|entry| entry.editor.as_str()),
        original,
    )
}

pub(super) fn render_card(
    id: &str,
    rev: i64,
    definition: &TaskDefinition,
    edited_by: Option<&str>,
    original: Option<&str>,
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
                policy.redact_bounded(&encoded, EVIDENCE_BYTES)
            ))
        })
        .transpose()?
        .unwrap_or_default();
    let brief = render_task_definition(&scope.task, scope.rev, definition, history, policy)?;
    let brief = policy.redact_text(&brief);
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
use eliot_store::{
    BriefFacts, CompactedTaskOmissions, MAX_HANDOFF_TASK_BYTES, TaskInstruction,
    TaskOmissionObservation,
};

const INSTRUCTIONS: &str = "instructions.json";
const MAX_INSTRUCTIONS_BYTES: usize = 896 * 1024;
const MAX_OMISSION_SOURCES: usize = 32;

pub(super) async fn task_blob(
    git: &GitProbe,
    root: &Path,
    commit: &str,
    path: &str,
    deadline: Instant,
) -> Result<String> {
    let spec = format!("{commit}:{path}");
    let output = git
        .workspace_command(root, &["cat-file", "blob", &spec], deadline)
        .await?;
    if output.code != 0 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            format!("saved task entry {path} is unreadable"),
        ));
    }
    String::from_utf8(output.stdout).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "saved task entry is not valid UTF-8",
        )
    })
}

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

pub(crate) async fn read_handoff_task(
    data_root: &Path,
    task_ref: &str,
    task_command: String,
    policy: &SecretPolicy,
) -> Result<BriefFacts> {
    let git = GitProbe::new()?;
    let root = crate::work_truth_repo::existing(data_root).await?;
    let _read_lane = crate::work_truth_repo::write_lane().await;
    let deadline = Instant::now() + GIT_TIME;
    let commit = task_commit(&git, &root, task_ref, deadline)
        .await
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unavailable,
                "bound Git task record is unreadable",
            )
        })?;
    let files = entries(&git, &root, &commit, deadline).await?;
    let task_text =
        policy.redact_text(&task_blob(&git, &root, &commit, "task.md", deadline).await?);
    let task_inputs = read_inputs(&git, &root, &commit, &files, deadline).await?;
    let mut note = String::new();
    let mut source_count = 0;
    let mut task_sources_truncated = false;
    if let Some((_, _, tree, _)) = files.iter().find(|entry| entry.3 == "sources") {
        let sources = entries(&git, &root, tree, deadline).await?;
        note = "\n\nSaved task sources from the Git record (quoted data):\n".to_owned();
        for (_, _, _, name) in sources {
            let path = format!("sources/{name}");
            let text = policy.redact_text(&task_blob(&git, &root, &commit, &path, deadline).await?);
            let heading = format!("\nSaved source {}\n", policy.redact_text(&name));
            let quoted = eliot_core::fence_untrusted_text(&text);
            if note.len() + heading.len() + quoted.len() + 1 > MAX_HANDOFF_TASK_BYTES / 2 {
                note.push_str(&format!(
                    "\n[TRUNCATED: full saved sources at {task_ref}:sources/]"
                ));
                task_sources_truncated = true;
                break;
            }
            note.push_str(&heading);
            note.push_str(&quoted);
            note.push('\n');
            source_count += 1;
        }
    }
    Ok(BriefFacts {
        task_command: Some(task_command),
        task_ref: Some(task_ref.to_owned()),
        task_note: Some(note),
        saved_sources: Some(source_count),
        task_sources_truncated,
        task_text: Some(task_text),
        task_inputs,
        ..BriefFacts::default()
    })
}

pub(super) async fn read_inputs(
    git: &GitProbe,
    root: &Path,
    commit: &str,
    files: &[(String, String, String, String)],
    deadline: Instant,
) -> Result<TaskInputs> {
    if !files.iter().any(|entry| entry.3 == INSTRUCTIONS) {
        let card = task_blob(git, root, commit, "card.json", deadline).await?;
        let card: Value = serde_json::from_str(&card)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "legacy task card is malformed"))?;
        let original = match (
            card["task_command"].as_str(),
            card["agent"].as_str(),
            card["generation"].as_i64(),
        ) {
            (Some(id), Some(source), Some(generation)) => Some(TaskInstruction {
                command_id: id.to_owned(),
                source: source.to_owned(),
                generation,
                principal: "unverified".to_owned(),
                verb: "send".to_owned(),
                state: eliot_core::CommandState::Unknown,
                admission_order: None,
                text: String::new(),
            }),
            _ => None,
        };
        return Ok(TaskInputs {
            original,
            history_incomplete: true,
            ..TaskInputs::default()
        });
    }
    let text = task_blob(git, root, commit, INSTRUCTIONS, deadline).await?;
    serde_json::from_str(&text).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "saved task instructions are malformed",
        )
    })
}

pub(crate) async fn record_task_inputs(
    data_root: &Path,
    task_ref: &str,
    original: Option<TaskInstruction>,
    corrections: Vec<TaskInstruction>,
    omitted: BTreeMap<String, TaskOmissionObservation>,
    history_unresolved: bool,
) -> Result<TaskInputs> {
    let git = GitProbe::new()?;
    let root = crate::work_truth_repo::existing(data_root).await?;
    let _write_lane = crate::work_truth_repo::write_lane().await;
    let deadline = Instant::now() + GIT_TIME;
    let commit = task_commit(&git, &root, task_ref, deadline)
        .await
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unavailable,
                "bound Git task record is unreadable",
            )
        })?;
    let mut files = entries(&git, &root, &commit, deadline).await?;
    let mut inputs = read_inputs(&git, &root, &commit, &files, deadline).await?;
    let previous = inputs.clone();
    inputs.history_unresolved |= history_unresolved;
    if let Some(original) = original
        && inputs
            .original
            .as_ref()
            .is_none_or(|current| current.command_id == original.command_id)
    {
        inputs.original = Some(original);
    }
    for (source, observation) in omitted {
        if source_is_compacted(&inputs, &source) {
            continue;
        }
        let retained = inputs
            .corrections
            .iter()
            .filter(|entry| {
                instruction_source(entry) == source
                    && entry
                        .admission_order
                        .is_none_or(|order| order <= observation.through)
            })
            .count();
        // Store scans are overlapping observations. Exclude any older
        // corrections still saved in Git before raising the lower bound.
        let count = inputs.omitted.entry(source.clone()).or_default();
        *count = (*count).max(observation.count.saturating_sub(retained));
        advance_omission_bound(&mut inputs, source, observation.through);
    }
    for correction in corrections {
        if let Some(old) = inputs
            .corrections
            .iter_mut()
            .find(|old| old.command_id == correction.command_id)
        {
            old.state = correction.state;
            old.admission_order = old.admission_order.or(correction.admission_order);
        } else if !correction.admission_order.is_some_and(|order| {
            inputs
                .omitted_through
                .get(&instruction_source(&correction))
                .is_some_and(|through| order <= *through)
        }) {
            // An exact correction recovered from an older source may already
            // be represented in a compacted aggregate without individual IDs.
            if source_is_compacted(&inputs, &instruction_source(&correction))
                && let Some(compacted) = &mut inputs.compacted
            {
                compacted.count = compacted.count.saturating_sub(1);
            }
            inputs.compacted_omissions = inputs.compacted_omissions.saturating_sub(1);
            inputs.corrections.push(correction);
        }
    }
    compact_omission_sources(&mut inputs);
    if previous == inputs {
        return Ok(inputs);
    }
    let mut encoded = encode_task_inputs(&inputs)?;
    while encoded.len() > MAX_INSTRUCTIONS_BYTES {
        if inputs.corrections.is_empty() {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Git task instruction metadata exceeds its bound",
            ));
        }
        let removed = inputs.corrections.remove(0);
        let source = instruction_source(&removed);
        if source_is_compacted(&inputs, &source)
            && let Some(compacted) = &mut inputs.compacted
        {
            compacted.count = compacted.count.saturating_add(1);
        } else {
            let count = inputs.omitted.entry(source.clone()).or_default();
            *count = count.saturating_add(1);
            if let Some(order) = removed.admission_order {
                advance_omission_bound(&mut inputs, source, order);
            }
        }
        compact_omission_sources(&mut inputs);
        encoded = encode_task_inputs(&inputs)?;
    }
    let blob = write_blob(&git, &root, &encoded, deadline).await?;
    files.retain(|entry| entry.3 != INSTRUCTIONS);
    files.push((
        "100644".to_owned(),
        "blob".to_owned(),
        blob,
        INSTRUCTIONS.to_owned(),
    ));
    let tree = write_tree(&git, &root, &files, deadline).await?;
    publish_task(&git, &root, task_ref, &tree, &commit, None, deadline).await?;
    Ok(inputs)
}

fn compact_omission_sources(inputs: &mut TaskInputs) {
    // Agent IDs grow monotonically along a handoff. Keep the largest source
    // identities to preserve deduplication for the current and recent sources.
    while inputs.omitted.len() > MAX_OMISSION_SOURCES {
        let source = inputs
            .omitted
            .keys()
            .min_by_key(|key| source_order(key))
            .cloned()
            .expect("omission map exceeds its nonzero bound");
        inputs.omitted_through.remove(&source);
        if let Some(omitted) = inputs.omitted.remove(&source) {
            if let Some(through) = source_order(&source) {
                let count = inputs
                    .compacted
                    .map_or(omitted, |prior| prior.count.saturating_add(omitted));
                inputs.compacted = Some(CompactedTaskOmissions { through, count });
            } else {
                inputs.compacted_omissions = inputs.compacted_omissions.max(omitted);
            }
        }
    }
}

fn instruction_source(input: &TaskInstruction) -> String {
    format!("{}/{}", input.source, input.generation)
}

fn source_order(key: &str) -> Option<(i64, i64)> {
    let (agent, generation) = key.split_once('/')?;
    Some((
        eliot_core::parse_agent_id(agent).ok()?,
        generation.parse().ok()?,
    ))
}

fn source_is_compacted(inputs: &TaskInputs, key: &str) -> bool {
    // An older generation can return through a handoff to an existing
    // Agent. Its count may already be in the compacted total.
    inputs
        .compacted
        .zip(source_order(key))
        .is_some_and(|(compacted, source)| source <= compacted.through)
}

fn advance_omission_bound(inputs: &mut TaskInputs, source: String, order: (i64, i64)) {
    let through = inputs.omitted_through.entry(source).or_insert(order);
    *through = (*through).max(order);
}
